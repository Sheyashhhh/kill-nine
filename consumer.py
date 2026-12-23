"""Reads Wikipedia's public edit stream into SQLite. One process, one stream, three ways to commit.

  exact   events and stream position are saved in ONE transaction, restarts rewind 60 s, and the
          primary key discards whatever that replays
  late    events saved first, position saved now and then   -> a crash replays events: duplicates
  early   position saved first, events saved afterwards     -> a crash skips events: losses

`late` and `early` are here on purpose. They are the two bugs people ship.
Usernames and IP addresses are in the stream; they are dropped here and never stored.
"""
import json, re, sqlite3, sys, time
import requests

URL = "https://stream.wikimedia.org/v2/stream/recentchange"
AGENT = {"User-Agent": "kill-nine/0.1 (stream recovery experiment)"}
BATCH = 250
REWIND_MS = 60_000  # the most out-of-order event in the test window was about 26 s late
TOPICS = {"eqiad.mediawiki.recentchange", "codfw.mediawiki.recentchange"}  # one per data centre
REVERT = re.compile(r"\b(revert(ed|ing)?|undid|undo|rvv?|rollback)\b", re.I)
COLS = "topic, part, off, event_id, event_ts, wiki, kind, title, bot, is_revert"


def connect(path, mode):
    con = sqlite3.connect(path, timeout=30, isolation_level=None)
    con.execute("PRAGMA journal_mode=WAL")
    con.execute("PRAGMA synchronous=FULL")
    key = ", PRIMARY KEY (topic, part, off)) WITHOUT ROWID" if mode == "exact" else ")"
    con.execute(f"""CREATE TABLE IF NOT EXISTS events (topic TEXT, part INT, off INT, event_id TEXT, event_ts TEXT,
        wiki TEXT, kind TEXT, title TEXT, bot INT, is_revert INT{key}""")
    con.execute("CREATE TABLE IF NOT EXISTS position (one INT PRIMARY KEY CHECK (one = 1), last_id TEXT)")
    con.execute("CREATE TABLE IF NOT EXISTS dead_letters (reason TEXT, body TEXT)")
    con.execute("CREATE TABLE IF NOT EXISTS finished (topic TEXT PRIMARY KEY)")
    con.execute("CREATE TABLE IF NOT EXISTS lives (started REAL)")
    return con


def parse(body):
    """bytes -> row. Raises on anything malformed, so the caller can park it instead of dying."""
    e = json.loads(body)
    m = e["meta"]
    return (m["topic"], int(m["partition"]), int(m["offset"]), m["id"], m["dt"], e.get("wiki"), e.get("type"),
            e.get("title"), int(bool(e.get("bot"))), int(e.get("type") == "edit" and bool(REVERT.search(e.get("comment") or ""))))


def read_sse(lines):
    """Server-sent events -> (id, data). A message only counts once its blank line has arrived."""
    last_id, data = None, []
    for line in lines:
        if line == b"":
            if data:
                yield last_id, b"\n".join(data)
            data = []
        elif line.startswith(b"id:"):
            last_id = line[3:].strip().decode()
        elif line.startswith(b"data:"):
            data.append(line[5:].lstrip())


def write(con, rows, dead, mode):
    verb = "INSERT OR IGNORE" if mode == "exact" else "INSERT"
    con.executemany(f"{verb} INTO events ({COLS}) VALUES (?,?,?,?,?,?,?,?,?,?)", rows)
    con.executemany("INSERT INTO dead_letters VALUES (?,?)", dead)


def merge_position(old, new):
    """After a reconnect the server can report offset -1 ("no idea") for a quiet topic.
    Resuming from -1 means "from now", which silently skips the gap. Keep the last real position."""
    known = {p["topic"]: p for p in json.loads(old or "[]")}
    known.update({p["topic"]: p for p in json.loads(new) if p.get("offset") != -1 or p["topic"] not in known})
    return json.dumps(sorted(known.values(), key=lambda p: p["topic"]))


def rewind(last_id):
    """The stream resumes from a TIMESTAMP, but events are not in timestamp order. Anything older that was
    still queued behind the crash point is skipped for good. Step back; the primary key removes the overlap."""
    return json.dumps([{**p, "timestamp": p["timestamp"] - REWIND_MS} if "timestamp" in p else p for p in json.loads(last_id)])


def save_position(con, last_id):
    con.execute("INSERT INTO position VALUES (1, ?) ON CONFLICT (one) DO UPDATE SET last_id = excluded.last_id", (last_id,))


def commit(con, mode, rows, dead, last_id, n):
    if mode == "exact":
        con.execute("BEGIN IMMEDIATE")
        write(con, rows, dead, mode)
        save_position(con, last_id)
        con.execute("COMMIT")
    elif mode == "late":
        con.execute("BEGIN IMMEDIATE"); write(con, rows, dead, mode); con.execute("COMMIT")
        if n % 8 == 0:
            save_position(con, last_id)
    elif mode == "early":
        save_position(con, last_id)
        time.sleep(0.02)  # stands in for the enrichment call that usually sits here
        con.execute("BEGIN IMMEDIATE"); write(con, rows, dead, mode); con.execute("COMMIT")


def consume(path, mode, since, until):
    """Stops only when EVERY topic has passed `until`. The two data centres replay hours out of step,
    so stopping at the first late timestamp would drop almost the whole window."""
    con = connect(path, mode)
    con.execute("INSERT INTO lives VALUES (?)", (time.time(),))
    n, failures = 0, 0
    while True:
        row = con.execute("SELECT last_id FROM position").fetchone()
        rows, dead = [], []
        passed = {t for t, in con.execute("SELECT topic FROM finished")}
        position = row[0] if row else None
        try:
            with requests.get(URL, stream=True, timeout=(10, 20), params=None if row else {"since": since},
                              headers={**AGENT, **({"Last-Event-ID": rewind(row[0]) if mode == "exact" else row[0]} if row else {})}) as r:
                r.raise_for_status()
                for last_id, body in read_sse(r.iter_lines(chunk_size=65536)):
                    failures = 0
                    position = merge_position(position, last_id) if b'"offset":-1' in last_id.encode() else last_id
                    try:
                        ev = parse(body)
                    except (ValueError, KeyError, TypeError) as err:
                        dead.append((repr(err), body.decode("utf-8", "replace")))
                        continue
                    if ev[4] >= until:
                        if ev[0] not in passed:
                            passed.add(ev[0])
                            con.execute("INSERT OR IGNORE INTO finished VALUES (?)", (ev[0],))
                    elif ev[4] >= since:
                        rows.append(ev)
                    done = passed >= TOPICS
                    if len(rows) >= BATCH or done:
                        n += 1
                        commit(con, mode, rows, dead, position, n)
                        if n == 1:
                            print("flowing", flush=True)  # tells the chaos runner that data is moving
                        rows, dead = [], []
                    if done:
                        return
        except requests.RequestException as err:
            failures += 1
            if failures > 6:
                raise
            print("reconnect:", type(err).__name__, flush=True)
            time.sleep(min(2 ** failures, 20))


if __name__ == "__main__":
    consume(*sys.argv[1:5])

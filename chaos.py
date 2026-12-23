"""Crash the consumer, over and over, and count exactly what each commit style lost or repeated.

Four runs read the same past window of real edits, side by side:
  control   the exact consumer, never touched
  exact / late / early   hard-killed at random moments (no signal, no cleanup), then restarted
Every event has a Kafka offset, so the comparison with control is a set difference, not an estimate.
"""
import json, os, random, sqlite3, subprocess, sys, time
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path

HERE = Path(__file__).parent
DATA = Path(os.environ.get("KILL_DATA", HERE / "data"))
SINCE, UNTIL = "2026-12-22T10:00:00.000Z", "2026-12-22T10:40:00.000Z"
KILLS = 30


def run(name, mode, kills, seed):
    rng, db = random.Random(seed), DATA / f"{name}.db"
    for f in DATA.glob(f"{name}.db*"):
        f.unlink()
    log = open(DATA / f"{name}.log", "w")
    done, t0 = 0, time.time()
    while True:
        p = subprocess.Popen([sys.executable, str(HERE / "consumer.py"), str(db), mode, SINCE, UNTIL],
                             stdout=subprocess.PIPE, stderr=log, text=True)
        # Start the clock only once data is moving. Killing a process that is still importing proves nothing.
        for line in p.stdout:
            if line.startswith("flowing"):
                break
        try:
            code = p.wait(timeout=rng.uniform(0.02, 0.9) if done < kills else None)
        except subprocess.TimeoutExpired:
            p.kill()  # TerminateProcess on Windows, SIGKILL elsewhere: the process gets no chance to tidy up
            p.wait()
            done += 1
            continue
        if code:
            raise RuntimeError(f"{name} failed, see {log.name}")
        return {"kills": done, "seconds": round(time.time() - t0, 1)}


def offsets(name):
    con = sqlite3.connect(DATA / f"{name}.db")
    rows = con.execute("SELECT topic, off, count(*) FROM events GROUP BY 1, 2").fetchall()
    return {(t, o): n for t, o, n in rows}, con.execute("SELECT count(*) FROM dead_letters").fetchone()[0]


def main():
    DATA.mkdir(parents=True, exist_ok=True)
    plan = [("control", "exact", 0), ("exact", "exact", KILLS), ("late", "late", KILLS), ("early", "early", KILLS)]
    with ThreadPoolExecutor(4) as ex:
        stats = dict(zip([p[0] for p in plan], ex.map(lambda a: run(a[1][0], a[1][1], a[1][2], a[0]), enumerate(plan))))
    truth, dead = offsets("control")
    out = {"window": [SINCE, UNTIL], "events": len(truth), "dead_letters": dead, "runs": {}}
    for name, *_ in plan:
        got, _ = offsets(name)
        out["runs"][name] = {**stats[name], "rows": sum(got.values()), "missing": len(truth.keys() - got.keys()),
                             "unexpected": len(got.keys() - truth.keys()), "repeated": sum(n - 1 for n in got.values())}
    (HERE / "results/chaos.json").write_text(json.dumps(out, indent=1))
    print(json.dumps(out, indent=1))


if __name__ == "__main__":
    main()

import json, sys
from pathlib import Path
import pytest
sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
import consumer as c


def row(off, topic="codfw.mediawiki.recentchange"):
    return (topic, 0, off, f"e{off}", "2026-12-22T10:00:00Z", "enwiki", "edit", "T", 0, 0)


def body(**over):
    e = {"meta": {"topic": "t", "partition": 0, "offset": 7, "id": "x", "dt": "2026-12-22T10:00:00Z"}, "type": "edit",
         "wiki": "hiwiki", "title": "Pune", "bot": False, "comment": "", "user": "someone"}
    return json.dumps({**e, **over}).encode()


def pos(**offs):
    return json.dumps([{"topic": t, "partition": 0, "offset": o} for t, o in offs.items()])


def test_replayed_batch_is_harmless_only_for_exact(tmp_path):
    for mode, expect in (("exact", 3), ("late", 6)):
        con = c.connect(tmp_path / f"{mode}.db", mode)
        for _ in range(2):
            c.commit(con, mode, [row(1), row(2), row(3)], [], pos(a=3), 1)
        assert con.execute("SELECT count(*) FROM events").fetchone()[0] == expect


def test_exact_saves_events_and_position_together_or_not_at_all(tmp_path, monkeypatch):
    con = c.connect(tmp_path / "x.db", "exact")
    monkeypatch.setattr(c, "save_position", lambda *a: (_ for _ in ()).throw(RuntimeError("power cut")))
    with pytest.raises(RuntimeError):
        c.commit(con, "exact", [row(1)], [], pos(a=1), 1)
    con.close()
    con = c.connect(tmp_path / "x.db", "exact")
    assert con.execute("SELECT count(*) FROM events").fetchone()[0] == 0


def test_server_cannot_overwrite_a_known_position_with_minus_one():
    merged = {p["topic"]: p["offset"] for p in json.loads(c.merge_position(pos(a=50, b=9), pos(a=-1, b=12)))}
    assert merged == {"a": 50, "b": 12}


def test_restart_steps_back_in_time_but_leaves_offsets_alone():
    at = json.dumps([{"topic": "a", "timestamp": 100_000}, {"topic": "b", "offset": 5}])
    assert json.loads(c.rewind(at)) == [{"topic": "a", "timestamp": 40_000}, {"topic": "b", "offset": 5}]


def test_half_a_message_is_not_a_message():
    lines = [b"id: 1", b"data: one", b"", b"id: 2", b"data: tw"]  # connection dies mid-event
    assert list(c.read_sse(lines)) == [("1", b"one")]


def test_usernames_are_not_kept():
    assert "someone" not in c.parse(body())


@pytest.mark.parametrize("bad", [b"{", b"{}", b'{"meta": null}'])
def test_malformed_events_raise_so_they_can_be_parked(bad):
    with pytest.raises((ValueError, KeyError, TypeError)):
        c.parse(bad)


@pytest.mark.parametrize("comment, is_revert", [("Reverted edits by X", 1), ("Undid revision 12", 1), ("rvv", 1), ("added a river", 0)])
def test_revert_detection(comment, is_revert):
    assert c.parse(body(comment=comment))[-1] == is_revert

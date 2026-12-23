# Kill Nine

**A stream reader that survives being killed, with proof.**

![Three rows of dots, each dot 100 Wikipedia edits, after 30 kills each. Saving its place first, then the data: 2,750 edits lost. Saving the data first and its place now and then: 18,500 saved twice and 1 lost. Saving both together: 0 saved twice, 0 lost.](chart.png)

It reads Wikipedia's live edit stream into a database. A second program kills it without warning, 30 times, at random moments while data is flowing. Every edit carries a Kafka offset, so what went missing or got repeated is counted exactly, against a run that was left alone.

## What happened

40 minutes of real edits, 81,546 events, 30 kills each:

| How it saves its place | Lost | Repeated |
|---|---:|---:|
| Position first, data second (`early`) | 2,750 | 0 |
| Data first, position now and then (`late`) | 1 | 18,500 |
| Both in one transaction, rewind on restart (`exact`) | **0** | **0** |

The first two are bugs people really ship, included on purpose. Kill times are random, so their exact counts change from run to run.

## Three things that went wrong first

1. **It lost 2 events.** The stream resumes from a timestamp, but events are not in timestamp order (the worst was 26 seconds late). An older event behind the crash point was skipped. Restarts now rewind 60 seconds, and the primary key drops the repeats.
2. **It nearly dropped everything.** Two data centres replay hours out of step. "Stop at the first late event" ended the run after 2 events. It now waits for every topic to pass the end.
3. **The server can hand back position `-1`.** Saving that means "resume from now", which skips the gap. A known position is never replaced by `-1`.

## Run it

    pip install -r requirements.txt
    python chaos.py            # about 2.5 minutes, needs internet
    python chart.py            # redraws the picture
    python -m pytest tests

Wikipedia keeps only recent history, so move `SINCE` and `UNTIL` in `chaos.py` to a day in the last week.

## Limits

One process, one stream, SQLite. "Exactly once" here means in the database, not across a network of services. Usernames and IP addresses are in the stream; they are dropped and never stored. Analysis models are in `marts.sql` (DuckDB).

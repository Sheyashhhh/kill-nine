-- Runs on the finished event table. `ev` = events typed and de-duplicated by Kafka offset.
CREATE OR REPLACE VIEW ev AS
SELECT topic, part, off, event_id, CAST(event_ts AS TIMESTAMPTZ) AS ts, wiki, kind, title, bot = 1 AS bot, is_revert = 1 AS is_revert
FROM src.events QUALIFY row_number() OVER (PARTITION BY topic, part, off ORDER BY event_ts) = 1;

CREATE OR REPLACE TABLE minute_rate AS
SELECT date_trunc('minute', ts) AS minute, count(*) AS events, count(*) FILTER (bot) AS bot_events,
       count(*) FILTER (is_revert) AS reverts FROM ev GROUP BY 1 ORDER BY 1;

-- How late is an event? Compare it with the newest timestamp already seen in the same partition.
CREATE OR REPLACE TABLE lateness AS
SELECT topic, count(*) AS events, count(*) FILTER (late_ms > 0) AS out_of_order,
       quantile_cont(late_ms, 0.999) AS p999_ms, max(late_ms) AS max_ms
FROM (SELECT topic, greatest(0, epoch_ms(max(ts) OVER (PARTITION BY topic, part ORDER BY off)) - epoch_ms(ts)) AS late_ms FROM ev)
GROUP BY 1;

CREATE OR REPLACE TABLE wikis AS
SELECT wiki, count(*) AS edits, avg(bot::INT) AS bot_share, sum(is_revert::INT) AS reverts
FROM ev WHERE kind IN ('edit', 'new') GROUP BY 1 ORDER BY 2 DESC;

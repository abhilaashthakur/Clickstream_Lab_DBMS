-- =====================================================================================
-- Integration, Streams, and ML Workloads: complete lab script (DuckDB)
-- Runs in https://dbfiddle.dev/ (choose DuckDB), the DuckDB CLI, or Python duckdb.
-- PART A = the exact example from the slides.  PART B = the full mini-database.
-- Expected results (with the default settings) are written as comments under each query.
-- =====================================================================================

-- =====================================================================================
-- PART A: slide 7 "Build it in the browser" (run this alone first)
-- =====================================================================================
CREATE TABLE events(event_id INT, user_id INT, event_ts TIMESTAMP, event_type VARCHAR);
INSERT INTO events VALUES (1,7,'2026-11-08 10:00:10','view'),(2,7,'2026-11-08 10:00:40','click'),(3,8,'2026-11-08 10:01:05','view');

-- Aggregate per minute
SELECT date_trunc('minute', event_ts) AS minute, count(*) FROM events GROUP BY 1 ORDER BY 1;
-- expected: 10:00 -> 2, 10:01 -> 1

-- Previous event per user
SELECT user_id, event_ts, event_type,
       LAG(event_type) OVER (PARTITION BY user_id ORDER BY event_ts) AS prev_event
FROM events ORDER BY user_id, event_ts;
-- expected: user 7: view (prev NULL), click (prev view); user 8: view (prev NULL)

-- Question for class: this input is FINITE. What changes if rows keep arriving forever,
-- and some arrive late? -> PART B.
DROP TABLE events;

-- =====================================================================================
-- PART B1: schema (two sources, integration view, watermark, windows, feature store, model)
-- =====================================================================================
DROP VIEW IF EXISTS training_naive; DROP VIEW IF EXISTS training_point_in_time; DROP VIEW IF EXISTS in_db_scores;
DROP VIEW IF EXISTS active_model; DROP VIEW IF EXISTS online_features; DROP VIEW IF EXISTS live_features;
DROP VIEW IF EXISTS user_sequence; DROP VIEW IF EXISTS sessions; DROP VIEW IF EXISTS hopping_2m; DROP VIEW IF EXISTS tumbling_1m;
DROP VIEW IF EXISTS stream_clock; DROP VIEW IF EXISTS events_accepted; DROP VIEW IF EXISTS events_flagged;
DROP VIEW IF EXISTS rejected_events; DROP VIEW IF EXISTS events;
DROP TABLE IF EXISTS model_registry; DROP TABLE IF EXISTS labels; DROP TABLE IF EXISTS feature_snapshots;
DROP TABLE IF EXISTS minute_state; DROP TABLE IF EXISTS action_map; DROP TABLE IF EXISTS app_events;
DROP TABLE IF EXISTS web_events; DROP TABLE IF EXISTS user_profiles; DROP TABLE IF EXISTS stream_config;

-- Stream parameters are data, so every view below reads them
CREATE TABLE stream_config(
  id INT PRIMARY KEY, allowed_lateness_s INT NOT NULL, session_gap_s INT NOT NULL,
  late_policy VARCHAR NOT NULL CHECK (late_policy IN ('drop','update')));
INSERT INTO stream_config VALUES (1, 30, 60, 'drop');

-- Dimension: stable identity (user_id) plus mutable values (tier)
CREATE TABLE user_profiles(user_id INT PRIMARY KEY, tier VARCHAR NOT NULL, city VARCHAR, base_affinity DOUBLE NOT NULL);
INSERT INTO user_profiles VALUES (7,'Pro','Riga',0.45),(8,'Free','Berlin',0.20),(9,'Enterprise','London',0.65);

-- Source A: web tracker, strict schema, integrity enforced by the DB
CREATE TABLE web_events(
  event_id INT PRIMARY KEY,                       -- duplicate delivery is rejected (idempotent ingestion)
  user_id INT NOT NULL,
  event_ts TIMESTAMP NOT NULL,                    -- event time (when it happened)
  ingest_ts TIMESTAMP NOT NULL,                   -- processing time (when we received it)
  event_type VARCHAR NOT NULL CHECK (event_type IN ('view','click','add_to_cart','purchase')),
  page VARCHAR);

-- Source B: mobile app, different schema, raw landing zone (no constraints)
CREATE TABLE app_events(
  msg_id VARCHAR, uid VARCHAR, ts_ms BIGINT, received_at TIMESTAMP,
  action VARCHAR, tier VARCHAR, app_version VARCHAR);

CREATE TABLE action_map(app_action VARCHAR PRIMARY KEY, event_type VARCHAR NOT NULL);
INSERT INTO action_map VALUES ('open','view'),('tap','click'),('cart','add_to_cart'),('buy','purchase');

-- Integration: one logical event log over both sources
CREATE VIEW events AS
SELECT concat('web-', event_id) AS event_id, 'web' AS source, user_id, event_ts, ingest_ts, event_type
FROM web_events
UNION ALL
SELECT concat('app-', a.msg_id), 'app', TRY_CAST(replace(a.uid, 'u-', '') AS INT),
       epoch_ms(a.ts_ms), a.received_at, m.event_type
FROM app_events a JOIN action_map m ON a.action = m.app_action
WHERE TRY_CAST(replace(a.uid, 'u-', '') AS INT) IS NOT NULL;

CREATE VIEW rejected_events AS
SELECT a.msg_id, a.uid, a.action,
       CASE WHEN m.app_action IS NULL THEN 'unknown action code' ELSE 'unparseable user id' END AS reason
FROM app_events a LEFT JOIN action_map m ON a.action = m.app_action
WHERE m.app_action IS NULL OR TRY_CAST(replace(a.uid, 'u-', '') AS INT) IS NULL;

-- Watermark at the moment each event arrived, and its arrival status
CREATE VIEW events_flagged AS
WITH a AS (
  SELECT e.*,
    max(e.event_ts) OVER (ORDER BY e.ingest_ts, e.event_id ROWS BETWEEN UNBOUNDED PRECEDING AND 1 PRECEDING) AS max_seen_before,
    CAST(row_number() OVER (ORDER BY e.ingest_ts, e.event_id) AS INT) AS arrival_no
  FROM events e)
SELECT a.*,
  a.max_seen_before - to_seconds(c.allowed_lateness_s) AS wm_at_arrival,
  CASE WHEN a.max_seen_before IS NULL OR a.event_ts >= a.max_seen_before THEN 'IN_ORDER'
       WHEN a.event_ts < a.max_seen_before - to_seconds(c.allowed_lateness_s) THEN 'LATE'
       ELSE 'OUT_OF_ORDER' END AS arrival_status,
  coalesce(a.event_ts < a.max_seen_before - to_seconds(c.allowed_lateness_s), false) AS is_late
FROM a CROSS JOIN stream_config c;

CREATE VIEW events_accepted AS
SELECT f.* FROM events_flagged f CROSS JOIN stream_config c
WHERE c.late_policy = 'update' OR NOT f.is_late;

CREATE VIEW stream_clock AS
SELECT max(ingest_ts) AS processing_now, max(event_ts) AS max_event_ts,
       max(event_ts) - to_seconds((SELECT allowed_lateness_s FROM stream_config)) AS watermark
FROM events;

-- Tumbling 1-minute windows (event time)
CREATE VIEW tumbling_1m AS
SELECT date_trunc('minute', event_ts) AS window_start,
       date_trunc('minute', event_ts) + INTERVAL '1 minute' AS window_end,
       CAST(count(*) AS INT) AS events,
       CAST(count(DISTINCT user_id) AS INT) AS users,
       CAST(count(*) FILTER (WHERE is_late) AS INT) AS late_included,
       CASE WHEN date_trunc('minute', event_ts) + INTERVAL '1 minute' > (SELECT watermark FROM stream_clock) THEN 'OPEN'
            WHEN count(*) FILTER (WHERE is_late) > 0 THEN 'UPDATED (late)'
            ELSE 'CLOSED' END AS state
FROM events_accepted
GROUP BY 1, 2;

-- Hopping windows: size 2 minutes, slide 1 minute (each event is in 2 windows)
CREATE VIEW hopping_2m AS
SELECT date_trunc('minute', e.event_ts) - h.back AS window_start,
       date_trunc('minute', e.event_ts) - h.back + INTERVAL '2 minutes' AS window_end,
       CAST(count(*) AS INT) AS events, CAST(count(DISTINCT e.user_id) AS INT) AS users
FROM events_accepted e CROSS JOIN (VALUES (INTERVAL '0 minutes'), (INTERVAL '1 minute')) h(back)
GROUP BY 1, 2;

-- Session windows: a new session starts after a gap > session_gap_s
CREATE VIEW sessions AS
WITH g AS (
  SELECT e.user_id, e.event_ts, e.event_type, c.session_gap_s,
         LAG(e.event_ts) OVER (PARTITION BY e.user_id ORDER BY e.event_ts) AS prev_ts
  FROM events_accepted e CROSS JOIN stream_config c),
s AS (
  SELECT *, CAST(sum(CASE WHEN prev_ts IS NULL OR event_ts - prev_ts > to_seconds(session_gap_s) THEN 1 ELSE 0 END)
          OVER (PARTITION BY user_id ORDER BY event_ts ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW) AS INT) AS session_no
  FROM g)
SELECT user_id, session_no, min(event_ts) AS session_start, max(event_ts) AS session_end,
       CAST(date_diff('second', min(event_ts), max(event_ts)) AS INT) AS duration_s,
       CAST(count(*) AS INT) AS events,
       string_agg(event_type, ' → ' ORDER BY event_ts) AS path,
       bool_or(event_type = 'purchase') AS converted
FROM s GROUP BY user_id, session_no;

-- Previous event per user (LAG over user / event time)
CREATE VIEW user_sequence AS
SELECT user_id, event_ts, event_type, source,
       coalesce(LAG(event_type) OVER w, 'START') AS prev_event,
       CAST(date_diff('second', LAG(event_ts) OVER w, event_ts) AS INT) AS gap_s
FROM events_accepted
WINDOW w AS (PARTITION BY user_id ORDER BY event_ts);

-- Incremental (stream) state, maintained by upserts
CREATE TABLE minute_state(window_start TIMESTAMP PRIMARY KEY, cnt INT NOT NULL, revisions INT NOT NULL, last_update TIMESTAMP);

-- Feature store: offline snapshots, plus the online view = the latest snapshot
CREATE TABLE feature_snapshots(
  user_id INT, computed_at TIMESTAMP, views INT, clicks INT, carts INT, purchases INT,
  PRIMARY KEY (user_id, computed_at));

CREATE VIEW live_features AS
SELECT u.user_id,
  CAST(count(e.event_id) FILTER (WHERE e.event_type = 'view') AS INT) AS views,
  CAST(count(e.event_id) FILTER (WHERE e.event_type = 'click') AS INT) AS clicks,
  CAST(count(e.event_id) FILTER (WHERE e.event_type = 'add_to_cart') AS INT) AS carts,
  CAST(count(e.event_id) FILTER (WHERE e.event_type = 'purchase') AS INT) AS purchases
FROM user_profiles u LEFT JOIN events e ON e.user_id = u.user_id
GROUP BY u.user_id;

CREATE VIEW online_features AS
SELECT * FROM feature_snapshots
QUALIFY row_number() OVER (PARTITION BY user_id ORDER BY computed_at DESC) = 1;

CREATE TABLE labels(user_id INT, label_ts TIMESTAMP, converted BOOLEAN);
INSERT INTO labels VALUES
  (7, TIMESTAMP '2026-11-08 10:01:35', true),
  (8, TIMESTAMP '2026-11-08 10:01:45', false),
  (9, TIMESTAMP '2026-11-08 10:02:45', true);

CREATE VIEW training_point_in_time AS
SELECT l.user_id, l.label_ts, l.converted, f.computed_at AS feature_ts, f.views, f.clicks, f.carts, f.purchases
FROM labels l ASOF LEFT JOIN feature_snapshots f
  ON l.user_id = f.user_id AND l.label_ts >= f.computed_at;

CREATE VIEW training_naive AS
SELECT l.user_id, l.label_ts, l.converted, o.computed_at AS feature_ts, o.views, o.clicks, o.carts, o.purchases,
       o.computed_at > l.label_ts AS leaks_future
FROM labels l LEFT JOIN online_features o ON o.user_id = l.user_id;

-- Model as data: logistic regression weights, versioned
CREATE TABLE model_registry(version INT PRIMARY KEY, w0 DOUBLE, w_views DOUBLE, w_clicks DOUBLE, w_carts DOUBLE, w_affinity DOUBLE);
INSERT INTO model_registry VALUES (1, -2.0, 0.1, 0.6, 1.2, 1.0);

CREATE VIEW active_model AS SELECT * FROM model_registry ORDER BY version DESC LIMIT 1;

CREATE VIEW in_db_scores AS
SELECT f.user_id, p.tier, m.version AS model_version, f.views, f.clicks, f.carts,
       round(1.0 / (1.0 + exp(-(m.w0 + m.w_views * f.views + m.w_clicks * f.clicks
                               + m.w_carts * f.carts + m.w_affinity * p.base_affinity))), 3) AS p_convert
FROM live_features f JOIN user_profiles p ON p.user_id = f.user_id CROSS JOIN active_model m;

-- =====================================================================================
-- PART B2: the stream. 13 messages, 2 sources. In a real stream they arrive one at a time
-- (order = ingest_ts / received_at); here we load them all and let the views replay arrival order.
-- =====================================================================================
INSERT INTO web_events (event_id, user_id, event_ts, ingest_ts, event_type, page) VALUES
  (1, 7, TIMESTAMP '2026-11-08 10:00:10', TIMESTAMP '2026-11-08 10:00:11', 'view', '/home'),
  (2, 7, TIMESTAMP '2026-11-08 10:00:40', TIMESTAMP '2026-11-08 10:00:41', 'click', '/product/42'),
  (3, 9, TIMESTAMP '2026-11-08 10:01:05', TIMESTAMP '2026-11-08 10:01:06', 'view', '/home'),
  (4, 7, TIMESTAMP '2026-11-08 10:01:30', TIMESTAMP '2026-11-08 10:01:31', 'add_to_cart', '/product/42'),
  (5, 7, TIMESTAMP '2026-11-08 10:02:05', TIMESTAMP '2026-11-08 10:02:06', 'purchase', '/checkout'),
  (6, 9, TIMESTAMP '2026-11-08 10:02:40', TIMESTAMP '2026-11-08 10:02:41', 'click', '/pricing'),
  (7, 8, TIMESTAMP '2026-11-08 10:04:30', TIMESTAMP '2026-11-08 10:04:31', 'view', '/home');

INSERT INTO app_events (msg_id, uid, ts_ms, received_at, action, tier, app_version) VALUES
  ('a1', 'u-8', 1794132055000, TIMESTAMP '2026-11-08 10:00:58', 'open', 'Free', '3.2'),
  ('a2', 'u-9', 1794132075000, TIMESTAMP '2026-11-08 10:01:17', 'cart', 'Enterprise', '3.2'),
  ('a3', 'u-8', 1794132050000, TIMESTAMP '2026-11-08 10:01:40', 'tap', 'Free', '3.2'),  -- happened 10:00:50, arrives 10:01:40 -> LATE
  ('a4', 'u-8', 1794132110000, TIMESTAMP '2026-11-08 10:02:20', 'tap', 'Free', '3.2'),  -- out of order but within lateness
  ('a5', 'u-9', 1794132170000, TIMESTAMP '2026-11-08 10:02:52', 'swipe', 'Enterprise', '3.2'),  -- unknown action code -> rejected
  ('a6', 'u-9', 1794132190000, TIMESTAMP '2026-11-08 10:03:12', 'buy', 'Enterprise', '3.2');

-- =====================================================================================
-- PART C: queries to run and discuss
-- =====================================================================================

-- C1 Integration: 13 messages -> 12 events, 1 rejected
SELECT source, count(*) AS events FROM events GROUP BY source;      -- web 7, app 5
SELECT * FROM rejected_events;                                       -- a5, 'unknown action code'

-- C2 Event time vs processing time, watermark at arrival
SELECT arrival_no, event_id, event_ts, ingest_ts, wm_at_arrival, arrival_status
FROM events_flagged ORDER BY arrival_no;
-- app-a3 = LATE (event 10:00:50 < watermark 10:01:00); app-a4 = OUT_OF_ORDER (10:01:50 >= 10:01:35)

SELECT date_trunc('minute', event_ts) AS minute, count(*) AS by_event_time FROM events GROUP BY 1 ORDER BY 1;   -- 4,4,2,1,1
SELECT date_trunc('minute', ingest_ts) AS minute, count(*) AS by_processing_time FROM events GROUP BY 1 ORDER BY 1; -- 3,4,3,1,1

-- C3 Windows (late policy = drop)
SELECT * FROM tumbling_1m ORDER BY window_start;   -- 10:00 -> 3 CLOSED, 10:01 -> 4, 10:02 -> 2, 10:03 -> 1, 10:04 -> 1 OPEN
SELECT * FROM hopping_2m ORDER BY window_start;    -- 2-minute windows sliding by 1 minute: 3, 7, 6, 3, 2, 1
SELECT * FROM sessions ORDER BY user_id, session_no; -- user 7: 1 session (converted); user 8: 2; user 9: 2

-- C4 Previous event per user
SELECT * FROM user_sequence ORDER BY user_id, event_ts;   -- user 7: purchase <- add_to_cart, gap 35 s

-- C5 Late policy: accept late events and update the closed window
UPDATE stream_config SET late_policy = 'update';
SELECT * FROM tumbling_1m ORDER BY window_start;   -- 10:00 -> 4, state 'UPDATED (late)'
UPDATE stream_config SET late_policy = 'drop';
-- Try also: UPDATE stream_config SET allowed_lateness_s = 90;  (nothing is late)  and = 10 (a3 and a4 late)

-- C6 Batch vs incremental: the stream path upserts ONE state row per event
INSERT INTO minute_state VALUES (TIMESTAMP '2026-11-08 10:00:00', 1, 1, TIMESTAMP '2026-11-08 10:00:11')
  ON CONFLICT (window_start) DO UPDATE SET cnt = cnt + 1, revisions = revisions + 1, last_update = EXCLUDED.last_update;
INSERT INTO minute_state VALUES (TIMESTAMP '2026-11-08 10:00:00', 1, 1, TIMESTAMP '2026-11-08 10:00:41')
  ON CONFLICT (window_start) DO UPDATE SET cnt = cnt + 1, revisions = revisions + 1, last_update = EXCLUDED.last_update;
SELECT * FROM minute_state;                         -- 10:00 -> cnt 2 after two events (incremental)
-- Rebuild (backfill) the state from the log = the batch answer:
DELETE FROM minute_state;
INSERT INTO minute_state SELECT window_start, events, 1, (SELECT processing_now FROM stream_clock) FROM tumbling_1m;
SELECT * FROM minute_state ORDER BY window_start;

-- C7 Integrity: both statements FAIL on purpose (run them one at a time)
-- INSERT INTO web_events VALUES (999, 7, TIMESTAMP '2026-11-08 10:00:00', TIMESTAMP '2026-11-08 10:00:01', 'hover', '/');  -- CHECK
-- INSERT INTO web_events SELECT * FROM web_events WHERE event_id = 7;                                       -- PRIMARY KEY

-- C8 Feature store: materialize snapshots at 3 moments (every 4 events)
INSERT OR REPLACE INTO feature_snapshots
SELECT u.user_id, TIMESTAMP '2026-11-08 10:01:06',
  CAST(count(e.event_id) FILTER (WHERE e.event_type = 'view') AS INT),
  CAST(count(e.event_id) FILTER (WHERE e.event_type = 'click') AS INT),
  CAST(count(e.event_id) FILTER (WHERE e.event_type = 'add_to_cart') AS INT),
  CAST(count(e.event_id) FILTER (WHERE e.event_type = 'purchase') AS INT)
FROM user_profiles u LEFT JOIN events e ON e.user_id = u.user_id AND e.ingest_ts <= TIMESTAMP '2026-11-08 10:01:06'
GROUP BY u.user_id;
INSERT OR REPLACE INTO feature_snapshots
SELECT u.user_id, TIMESTAMP '2026-11-08 10:02:06',
  CAST(count(e.event_id) FILTER (WHERE e.event_type = 'view') AS INT),
  CAST(count(e.event_id) FILTER (WHERE e.event_type = 'click') AS INT),
  CAST(count(e.event_id) FILTER (WHERE e.event_type = 'add_to_cart') AS INT),
  CAST(count(e.event_id) FILTER (WHERE e.event_type = 'purchase') AS INT)
FROM user_profiles u LEFT JOIN events e ON e.user_id = u.user_id AND e.ingest_ts <= TIMESTAMP '2026-11-08 10:02:06'
GROUP BY u.user_id;
INSERT OR REPLACE INTO feature_snapshots
SELECT u.user_id, TIMESTAMP '2026-11-08 10:04:31',
  CAST(count(e.event_id) FILTER (WHERE e.event_type = 'view') AS INT),
  CAST(count(e.event_id) FILTER (WHERE e.event_type = 'click') AS INT),
  CAST(count(e.event_id) FILTER (WHERE e.event_type = 'add_to_cart') AS INT),
  CAST(count(e.event_id) FILTER (WHERE e.event_type = 'purchase') AS INT)
FROM user_profiles u LEFT JOIN events e ON e.user_id = u.user_id AND e.ingest_ts <= TIMESTAMP '2026-11-08 10:04:31'
GROUP BY u.user_id;
SELECT * FROM online_features ORDER BY user_id;

-- Point-in-time training set (ASOF JOIN) vs naive join on latest features
SELECT * FROM training_point_in_time ORDER BY user_id;
-- user 7 @10:01:35 -> snapshot 10:01:06: clicks 1, carts 0, purchases 0  (correct)
SELECT * FROM training_naive ORDER BY user_id;
-- user 7 -> snapshot 10:04:31: purchases 1, leaks_future = true            (label leakage)

-- C9 In-database ML inference (model weights are rows in a table)
SELECT * FROM in_db_scores ORDER BY user_id;        -- 7: 0.587, 8: 0.401, 9: 0.634 (model v1)
INSERT OR REPLACE INTO model_registry VALUES (2, -2.4, 0.1, 0.5, 1.6, 1.2);
SELECT * FROM in_db_scores ORDER BY user_id;        -- v2: 0.584, 0.277, 0.641

-- C10 Identity: reference vs embedded copy
UPDATE user_profiles SET tier = 'Pro' WHERE user_id = 8;
SELECT 'reference' AS approach, p.tier, count(*) AS app_events
FROM app_events a JOIN user_profiles p ON p.user_id = TRY_CAST(replace(a.uid,'u-','') AS INT)
WHERE a.uid = 'u-8' GROUP BY ALL
UNION ALL
SELECT 'embedded', a.tier, count(*) FROM app_events a WHERE a.uid = 'u-8' GROUP BY ALL;
-- reference says Pro (history rewritten); embedded copy still says Free (copies drift)

-- C11 Schema evolution and the physical plan
ALTER TABLE app_events ADD COLUMN screen VARCHAR;
SELECT count(*) FROM events;                        -- still 12: the view names its columns
EXPLAIN SELECT * FROM tumbling_1m;

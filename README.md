# Clickstream Lab: Integration, Streams, and ML Workloads

A browser mini-project for the 90-minute lesson **"Integration, Streams, and ML Workloads"** (`07_emerging_bilingual_90min`).
It turns the lesson's running case into a working database: *create a clickstream event table, insert timestamped events, aggregate per minute and compute the previous event per user*. It then covers every other topic on the slides: late arrivals, watermarks, integration and feature freshness, plus batch vs stream and ML inference inside or alongside the database.

## Files
| File | What it is |
|---|---|
| `index.html` | The lab workbench. A real DuckDB database (DuckDB-Wasm 1.29 / DuckDB 1.1.1) running in a Web Worker, with 8 lab steps that match the 8 slides, a scripted 13-message stream, live panels, "Ask · predict · verify" questions, a SQL console and a deliverable builder. |
| `presentation.html` | 8 slides that follow the PPT structure and timing (4 + 10 + 12 + 12 + 12 + 14 + 14 + 12 = 90 min), with speaker notes (N), read-aloud (V) and a link from each slide to the matching lab step. |
| `lab.sql` | The same database as plain SQL for **dbfiddle.dev → DuckDB**, the DuckDB CLI or Python. Part A = the exact slide-7 example; Part B = the full schema and stream; Part C = queries with the expected results written as comments. |
| `narration.txt` | The spoken text for every slide and lab step (edit it to change what is said). |
| `make_audio.bat` / `make_audio.ps1` | Turns `narration.txt` into audio files in `audio/` with the voice built into Windows (offline, nothing to install). |
| `audio/` | `slide-01.wav` … `slide-08.wav` and `step-01.wav` … `step-08.wav`, played by the 🔊 buttons. |
| `README.md` | This file. |

## How to run
1. Unzip the folder.
2. Start a local web server in it (needed for the module script and the Web Worker):
   ```bash
   python -m http.server 8080
   ```
3. Open **http://localhost:8080/index.html** (Chrome, Edge or Firefox). The first load downloads DuckDB-Wasm (~7 MB) from cdn.jsdelivr.net, so internet access is required.
4. Slides: **http://localhost:8080/presentation.html** (← → navigate, V play narration, S stop, N speaker notes, D day/night).
5. No server at all? Open https://dbfiddle.dev/, choose DuckDB, paste `lab.sql` Part A and run it, then Part B and C.

**Day / night mode:** use the day/night button (it shows the mode it switches to: **🌙 Night mode** while in day mode, **☀️ Day mode** while in night mode) in the lab header or the slides' top bar (key **D** in the slides). Both pages start in the computer's own light/dark setting, then remember your choice in the browser and share it between the two pages.

**Narration audio:** the 🔊 *Play* buttons (slides: key **V**) play the recorded files in `audio/`, so playback does not depend on the browser's voices. To re-record after editing `narration.txt`, double-click `make_audio.bat` (Windows). If a file is missing, the page falls back to the browser's own voice.

**Restart:** press **↺ Reset database** (drops and recreates all tables, 0 events), or reload the tab (a new in-memory database).

## The data
- `web_events`: web tracker. Strict schema with `PRIMARY KEY(event_id)` and a `CHECK` on `event_type`.
- `app_events`: mobile app, raw landing zone with a different schema (`uid 'u-8'`, epoch-ms `ts_ms`, action codes, an embedded `tier`).
- `action_map` + view **`events`**: integration into one append-only event log. Unknown codes go to `rejected_events`.
- `stream_config`: allowed lateness (30 s), late policy (`drop` / `update`), session gap (60 s), stored as data.
- 13 scripted messages: 12 valid, 1 rejected (`swipe`), 1 **late** (`app-a3`), 1 **out of order but not late** (`app-a4`).

## Topic coverage (PPT → where it is in the project)
| Topic from the PPT | Lab panel / object | lab.sql |
|---|---|---|
| Create event table, insert timestamped events | Stream controls, `web_events`, `app_events` | A, B2 |
| Aggregate per minute | Panel 3, tumbling 1-min windows (`tumbling_1m`) | A, C3 |
| Previous event per user (LAG over user/time) | Panel 4 (`user_sequence`) | A, C4 |
| Batch vs stream | Panel 5: full recompute vs `minute_state` upserts, rebuild (backfill) | C6 |
| Event time vs processing time | Panel 2: arrival log, the same events counted by two clocks | C2 |
| Windowing | Panel 3: tumbling, hopping (2 min / 1 min), session (gap) | C3 |
| Watermarks and late arrivals | Panel 2 + KPIs: watermark at arrival, LATE / OUT_OF_ORDER, drop vs update policy | C2, C5 |
| Schema / data integration | Panel 1: two schemas → `events` view, `action_map`, rejects, schema change | C1, C11 |
| Feature stores and freshness | Panel 6: snapshots, online store, staleness, point-in-time (ASOF) vs naive join | C8 |
| ML inference inside vs alongside the DB | Panel 7: SQL scoring on live features vs an external JS service (snapshot + cached model + network) | C9 |
| Model & representation: identity, embedding vs reference, update anomaly (slide 3 notes) | Panel 1: "User 8 upgrades to Pro" | C10 |
| Constraints vs methods vs application code (slide 4 notes) | Panel 1: invalid insert, duplicate redelivery; console EXPLAIN | C7, C11 |
| Read / write / integrity / schema-change costs (slide 5) | Panels 1 and 5 | C6, C11 |
| Browser playground with no setup (slide 6) | The whole lab + `lab.sql` for dbfiddle.dev | all |
| Deliverable: schema, query, result, justification (slide 8) | Deliverable panel (copy / download as Markdown) | — |
| "Ask, predict, verify" + discussion prompt | A predict box on every panel and slide; discussion prompt in step 8 | — |

## Expected results (defaults: 30 s lateness, Drop, 60 s gap, materialize every 4 events)
- `events` = 12 rows (web 7, app 5); `rejected_events` = `a5` (unknown action code).
- Per minute: by event time 4, 4, 2, 1, 1; by processing time 3, 4, 3, 1, 1.
- Tumbling: 10:00 → 3 (Drop) or 4 `UPDATED (late)` (Accept and update); 10:04 is still OPEN (watermark 10:04:00).
- Sessions: user 7 = 1 (converted), user 8 = 2, user 9 = 2.
- LAG: user 7 `purchase` ← `add_to_cart`, 35 s.
- Batch vs incremental after 12 events: 78 row-scans vs 12 upserts.
- Training: user 7 @ 10:01:35 → ASOF purchases 0; naive purchases 1 (`leaks_future`).
- In-DB scores, model v1: 0.587 / 0.401 / 0.634; after v2: 0.584 / 0.277 / 0.641.

## Trade-off defence (short version)
- **Event-time windows with a 30 s watermark:** correct per-minute counts despite out-of-order phones. Results are final 30 s after each minute. Events later than that are dropped (bounded state) or, with Update, re-emitted at extra cost.
- **Append-only log + views:** one source of truth, so any derived state can be rebuilt by replaying the log.
- **In-DB inference:** freshest features and no data movement, for models that SQL can express. Move scoring to an external service when the model needs a real ML runtime or independent scaling, and then manage feature staleness and model versions explicitly.
- **When this stops being enough:** a single-node engine re-scanning a table is fine for a lesson and for small data. Unbounded high-volume streams need a stream processor with checkpointed state (for example Flink or Kafka Streams).

## Notes and limitations
- The stream is simulated. "Processing time" is the `ingest_ts` stored with each message, so results are reproducible.
- Changing lateness or the policy re-classifies past events. A real engine decides once, at arrival; the lab re-evaluates so you can compare settings.
- The external model service is simulated in JavaScript with a 25 ms delay.
- Narration is pre-recorded with the Windows speech engine (`make_audio.bat`). No online text-to-speech service is used.

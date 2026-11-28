# NYC TAXI MOBILITY ANALYTICS 

NYC Yellow Taxi analytics project built on a medallion architecture (bronze → silver → gold).

**Disclaimer** - 
* This document is written via Databricks AI-Genie. It can contain errors.
* It is made on a free edition, which prevented creating any custom Unity catalog or schema. 
* Due to this, the complete medallion architecture is made under workspace(catalog) and default(schema).

## Project structure

* `Raw Data/` — source files: `taxi_zone_lookup.csv`, the TLC data dictionary PDF, and `Yellow Taxi Trip Data/yellow_tripdata_2026-01.parquet` (Jan 2026 yellow taxi trips, ~64 MB — untracked from Git on Nov 28; the canonical copy lives in the Unity Catalog volumes)
* `mobility_analytics/bronze/` — bronze-layer notebooks:
  * [Initial batch ingesiton](#notebook-202716205875642) — one-time batch load of the taxi zone lookup (trip loading removed — see Nov 8 log)
  * [Subsequent Stream Ingestion](#notebook-202716205875643) — Auto Loader stream that picks up new monthly trip files (sole trip ingestion path)
* `mobility_analytics/silver/` — silver-layer notebooks:
  * [silver_yellow_taxi_trips](#notebook-641325409170060) — conforms and validates the bronze trips
  * [silver_taxi_zone](#notebook-641325409170059) — deduplicates the zone lookup
  * [silver_join](#notebook-641325409170058) — enriches trips with zone/borough names into pickup/dropoff join views
* `mobility_analytics/gold/` — gold-layer notebooks:
  * [gold_aggregations](#notebook-641325409170055) — builds the gold aggregates: `gold_pickup_zone_summary` (pickups per day, zone, borough), `gold_dropoff_zone_summary`, and `gold_daily_trip_summary` (daily trips, fare, revenue, tips, averages)

## Data locations

* Unity Catalog volumes: `workspace.default.raw_data` (raw file staging), `workspace.default.taxi_trip_data` (streaming source for Auto Loader), `workspace.default.checkpoints` (stream checkpoint + schema location)
* Bronze tables: `workspace.default.bronze_taxi_zone_lookup`, `workspace.default.bronze_yellow_taxi_trips`
* Silver tables: `workspace.default.silver_yellow_taxi_trips`, `workspace.default.silver_taxi_zone_lookup`, `workspace.default.silver_pickup_join`, `workspace.default.silver_dropoff_join` (trips and both join views rebuilt clean on Nov 12 — the Nov 8 duplication is resolved)
* Gold tables: `workspace.default.gold_pickup_zone_summary` (pickups per day/zone/borough — rebuilt clean Nov 28, see work log), `workspace.default.gold_dropoff_zone_summary` (dropoffs per day/zone/borough — rebuilt clean Nov 28, see work log), `workspace.default.gold_daily_trip_summary` (daily trip/fare/revenue totals — built Nov 12 from clean data)

## How to run

Run the notebooks in medallion order (all streams use `Trigger.AvailableNow` — one-shot runs, not continuous):

1. **Bronze — [Subsequent Stream Ingestion](#notebook-202716205875643)** ingests new monthly parquet files from `workspace.default.taxi_trip_data` into `bronze_yellow_taxi_trips`. [Initial batch ingesiton](#notebook-202716205875642) is a one-time zone-lookup load only — never route trips through it again.
2. **Silver — [silver_taxi_zone](#notebook-641325409170059), [silver_yellow_taxi_trips](#notebook-641325409170060), [silver_join](#notebook-641325409170058)** — dedupes the zone lookup, conforms/validates trips, and enriches them with zone/borough names into the pickup/dropoff join views.
3. **Gold — [gold_aggregations](#notebook-641325409170055)** — drops and rebuilds the two zone summaries and the daily summary from the silver joins.

Cautions:

* Do not re-run a `writeStream` notebook twice without clearing its checkpoint — appended data duplicates (the cause of the Nov 7/Nov 8 incidents). When rebuilding a table on purpose, drop the table **and** clear its checkpoint directory first, as the gold notebook now does for the zone summaries.
* `Initial batch ingesiton` writes with `mode("overwrite")` — re-running it would wipe stream-appended data.
* Raw trip data is not in Git; stage new monthly files into `workspace.default.taxi_trip_data` and let Auto Loader pick them up.

## Work log

### Friday, Nov 6, 2026

* Initialized the Git repository and made the initial commit (`9bcdf45`) with this README.
* Set up the medallion folder layout `mobility_analytics/bronze|silver|gold`.
* Added raw source data: `taxi_zone_lookup.csv` (266 rows, taxi zone IDs → boroughs/zone names) and `yellow_tripdata_2026-01.parquet` under `Raw Data/`.
* Created the bronze-layer notebook `Initial batch ingesiton` and committed everything (`3e00357`, "Raw Data along with initial batch ingestion file in bronze layer").
* Uploaded both raw files into the Unity Catalog volume `workspace.default.raw_data`.

### Saturday, Nov 7, 2026

* Ran the bronze ingestion notebook end to end:
  * Set the working context to catalog `workspace`, schema `default`, and created the volume `workspace.default.raw_data`.
  * Read `taxi_zone_lookup.csv` (via `read_files` and PySpark) and `yellow_tripdata_2026-01.parquet` from the volume.
  * Added ingestion-audit columns `start_tmstp` (current timestamp) and `end_tmstp` (null) to each dataset.
  * Wrote the bronze tables in overwrite mode: `workspace.default.bronze_taxi_zone_lookup` and `workspace.default.bronze_yellow_taxi_trips`, then verified them with `SELECT *` checks.
* Added the TLC data dictionary (`data_dictionary_trip_records_yellow.pdf`) to `Raw Data/`.
* Created volumes `workspace.default.taxi_trip_data` (streaming source) and `workspace.default.checkpoints`, staged `yellow_tripdata_2026-01.parquet` into the former, and repointed the batch notebook's trip load to it.
* Created and ran the [Subsequent Stream Ingestion](#notebook-3744223301651798) notebook (Auto Loader `cloudFiles`, `addNewColumns` schema evolution, `Trigger.AvailableNow`, checkpoint at `/Volumes/workspace/default/checkpoints/bronze/`), appending to `workspace.default.bronze_yellow_taxi_trips`.
* Verified with row counts and found a duplicate-ingestion issue: the table now holds 7,449,778 rows — exactly 2× the source file's 3,724,889 — because the stream's first run (fresh checkpoint) re-ingested the January file already loaded by the batch notebook. Auto Loader dedupes files only against its own checkpoint, not against data written by other jobs. Going forward the checkpoint protects against re-processing; only the first run overlapped.
* Known follow-ups:
  * Deduplicate `bronze_yellow_taxi_trips` (stream-loaded rows are identifiable by `start_tmstp IS NULL`).
  * Do not re-run the batch notebook while it writes with `mode("overwrite")` — it would erase months appended by the stream.
  * Add `start_tmstp`/`end_tmstp` audit columns to the stream so its rows match the batch-loaded rows.

### Sunday, Nov 8, 2026

* Closed out the bronze duplicate-ingestion follow-ups from Nov 7:
  * Added `start_tmstp`/`end_tmstp` audit columns to the [Subsequent Stream Ingestion](#notebook-202716205875643) stream so stream-loaded rows match the batch convention.
  * Trimmed [Initial batch ingesiton](#notebook-202716205875642) to zone-lookup loading only — trips now enter bronze exclusively through the Auto Loader stream, removing the batch-vs-stream double-write risk entirely.
  * Verified `bronze_yellow_taxi_trips` is back to exactly one copy of the January file: 3,724,889 rows, all carrying today's stream-run `start_tmstp` (~03:33 UTC).
* Built the silver layer:
  * [silver_yellow_taxi_trips](#notebook-202716205875651) — streaming read of bronze; cast/renamed columns (`vendor_id`, `pickup_datetime`, `dropoff_datetime`, `pickup_location_id`, `dropoff_location_id`, ...); derived `trip_duration` (minutes, 2-dp); added `silver_processed_at`; applied validity filters (non-null timestamps/locations/amounts, non-negative fare/tip/total, pickup ≤ dropoff, positive duration, distinct non-zero pickup vs dropoff zones); `writeStream` append with `Trigger.AvailableNow` to `workspace.default.silver_yellow_taxi_trips` (checkpoint at `/Volumes/workspace/default/checkpoints/silver/`).
  * [silver_taxi_zone](#notebook-202716205875652) — filtered `Zone != 'N/A'` and deduplicated on `LocationID`; `writeStream` append to `workspace.default.silver_taxi_zone_lookup` — 264 rows (checkpoint at `/Volumes/workspace/default/checkpoints/silver/taxi_zone`).
* Found a new duplication in silver trips: `silver_yellow_taxi_trips` holds 6,945,060 rows — the notebook ran twice ~45 s apart (04:59:09 and 04:59:55 UTC) and each run appended the full set of 3,472,530 valid rows. Same failure mode as the bronze incident: the checkpoint state did not dedupe between runs, so everything was re-appended.
* Started [silver_join](#notebook-202716205875653) — trip enrichment with zone/borough names:
  * Added `payment_type_desc` (0 Flex Fare, 1 Credit card, 2 Cash, 3 No charge, 4 Dispute, 5 Unknown, 6 Voided trip) and `vendor_name` (1 Creative Mobile Technologies, 2 Curb Mobility, 6 Myle Technologies, 7 Helix); dropped rows with unmapped payment types.
  * Inner-joined trips to zones twice — once on `pickup_location_id`, once on `dropoff_location_id` — with curated column sets for the pickup and dropoff views.
  * First `writeStream` attempt (10:50 UTC) failed with `STATE_STORE_CHECKPOINT_LOCATION_NOT_EMPTY` — the checkpoint `/Volumes/workspace/default/checkpoints/silver/df_pickup_join/` still held state from an earlier attempt, so the stream refused to start on batch 0 and both join tables were created empty.
  * Cleared the stale checkpoint state and re-ran the notebook (~11:33 UTC): both streams completed and populated the tables — `silver_pickup_join` = 6,939,942 rows, `silver_dropoff_join` = 6,937,216 rows. Both join views inherit the silver-trips duplication (~2× the single-pass expectation of ~3.47M rows) because they were built over the still-duplicated `silver_yellow_taxi_trips`.
* Started the gold layer with the [gold_aggregations](#notebook-4287280999591709) notebook — exploratory `SELECT` against bronze only; no aggregations written yet.
* Known follow-ups:
  * Deduplicate or rebuild `silver_yellow_taxi_trips` (drop the second 3,472,530-row append), then re-run `silver_join` with fresh checkpoints so the join views are rebuilt from clean data.
  * Build the gold aggregations (borough/zone-level metrics) on top of the join views.

### Tuesday, Nov 10, 2026

* Built the first gold table in [gold_aggregations](#notebook-641325409170055):
  * Previewed `workspace.default.silver_pickup_join` to confirm its enriched schema (vendor name, zone/borough/service zone, amounts, trip duration).
  * Defined a streaming aggregation over `silver_pickup_join`: pickup counts per day, taxi zone, and borough (`cast(pickup_datetime as date)`, `pickup_location_id`, `Zone`, `Borough`).
  * Wrote it with `writeStream` in `outputMode("complete")` (required for aggregations without a watermark) and `Trigger.AvailableNow` to `workspace.default.gold_pickup_zone_summary`, checkpointed at `/Volumes/workspace/default/checkpoints/gold/pickup_zone_summary`.
  * Verified: 7,474 day-zone-borough rows whose `no_of_pickups` sum to 6,939,942 — exactly the full `silver_pickup_join` row count, i.e. the gold table still inherits the Nov 8 silver duplication (every duplicated row is counted).
  * Date-boundary note: a few trips in the January source file have pickup timestamps outside the month, so the summary includes 2025-12-31 (10 pickups) and 2026-02-01 (2 pickups).

### Thursday, Nov 12, 2026

* Closed out the silver-duplication follow-up from Nov 8:
  * Re-ran [silver_yellow_taxi_trips](#notebook-641325409170060) from bronze through a fresh checkpoint (`/Volumes/workspace/default/checkpoints/silver/taxi_trip`). Verified clean: 3,472,530 rows — exactly one copy of the valid trips — with a single uniform `silver_processed_at` run timestamp (~10:20 UTC).
  * Re-ran [silver_join](#notebook-641325409170058) over the cleaned trips: `silver_pickup_join` = 3,469,971 rows and `silver_dropoff_join` = 3,468,608 rows. The ~2× duplication is now fully resolved across the silver layer.
* Extended the gold layer in [gold_aggregations](#notebook-641325409170055):
  * Built `gold_daily_trip_summary` — daily totals (`total_trips`, `total_fare`, `total_revenue`, `total_tips`, `avg_fare`, `avg_distance`) via a `writeStream` in complete output mode with `Trigger.AvailableNow`, checkpoint at `/Volumes/workspace/default/checkpoints/gold/daily_trip_summary`. Verified: 33 day rows (2025-12-31 through 2026-02-01) whose `total_trips` sum to 3,469,971 — exactly the `silver_pickup_join` row count, confirming clean single-count data.
  * Attempted to rebuild `gold_pickup_zone_summary` from the cleaned data (dropped the table and re-ran the aggregation), but its old checkpoint at `/Volumes/workspace/default/checkpoints/gold/pickup_zone_summary` was left in place — the stream saw no new data and wrote nothing, so the table is currently empty (0 rows).
  * Built `gold_dropoff_zone_summary`, but as currently written it reads `silver_pickup_join` and groups by `pickup_datetime`/`pickup_location_id`, so it duplicates the pickup summary instead of counting dropoffs (7,474 rows summing to 3,469,971 pickups).
* Known follow-ups:
  * Rebuild `gold_pickup_zone_summary`: clear its checkpoint directory and re-run so the day/zone/borough pickup counts repopulate from the clean joins.
  * Fix `gold_dropoff_zone_summary` to aggregate `dropoff_datetime`/`dropoff_location_id` from `silver_dropoff_join`, then rebuild it.
  * Extend the gold layer with more aggregates on top of the join views (borough revenue, payment-type mix).
  * Commit the silver and gold notebook changes and this README update to Git.

### Saturday, Nov 28, 2026

* Full project audit and cleanup, closing the gold-layer follow-ups from Nov 12:
  * Fixed [gold_aggregations](#notebook-641325409170055): the dropoff aggregation now reads `silver_dropoff_join` grouped by `dropoff_datetime`/`dropoff_location_id` (it was mistakenly aggregating pickups), its count column was renamed to `no_of_dropoffs`, the shared `df` variable was split into `df_pickup_agg`/`df_dropoff_agg`, and the drop-tables cell now clears both zone summaries before a rebuild.
  * Cleared the stale gold checkpoints (`/Volumes/workspace/default/checkpoints/gold/pickup_zone_summary` and `.../dropoff_zone_summary`) that had been blocking rebuilds since Nov 12.
  * Dropped and rebuilt both zone summaries from the clean silver joins. Verified: `gold_pickup_zone_summary` = 7,474 day-zone-borough rows whose `no_of_pickups` sum to 3,469,971 — exactly the `silver_pickup_join` row count; `gold_dropoff_zone_summary` = 7,953 rows whose `no_of_dropoffs` sum to 3,468,608 — exactly the `silver_dropoff_join` row count. All three gold tables are now correct.
  * Repo hygiene: added `.gitignore` (raw trip data lives in Unity Catalog volumes, not Git) and untracked the 62 MB `yellow_tripdata_2026-01.parquet` (file kept on disk).
* Known follow-ups:
  * `end_tmstp` is still always NULL in bronze.
  * `silver_yellow_taxi_trips` has no dedup guard against accidental double-runs (the original duplication cause).
  * Merge `feature_20261112` into main via PR; optionally delete the merged feature branches on GitHub.
 

# NYC TAXI MOBILITY ANALYTICS 

NYC Yellow Taxi analytics project built on a medallion architecture (bronze → silver → gold).

**Disclaimer** - Written via Databricks AI-Genie. It can contain errors.

## Project structure

* `Raw Data/` — source files: `taxi_zone_lookup.csv`, `yellow_tripdata_2026-01.parquet` (Jan 2026 yellow taxi trips, ~64 MB), and the TLC data dictionary PDF
* `mobility_analytics/bronze/` — bronze-layer notebooks:
  * [Initial batch ingesiton](#notebook-573939973758709) — one-time batch load of the raw files
  * [Subsequent Stream Ingestion](#notebook-3744223301651798) — Auto Loader stream that picks up new monthly trip files
* `mobility_analytics/silver/`, `mobility_analytics/gold/` — reserved for the next layers (not yet built)

## Data locations

* Unity Catalog volumes: `workspace.default.raw_data` (raw file staging), `workspace.default.taxi_trip_data` (streaming source for Auto Loader), `workspace.default.checkpoints` (stream checkpoint + schema location)
* Bronze tables: `workspace.default.bronze_taxi_zone_lookup`, `workspace.default.bronze_yellow_taxi_trips`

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
* Notebook execution results, README, and the data-dictionary PDF are still uncommitted; next step: commit and push, then build the silver layer.

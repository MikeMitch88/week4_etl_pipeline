# Week 4 ETL Pipeline

A modular, idempotent ETL pipeline that extracts manufacturing plant sensor readings
(temperature, pressure, humidity, machine status), validates them against a 5-rule data
quality suite (Great Expectations), transforms them, and loads them into a SQLite warehouse.
Bad data never reaches the warehouse — the pipeline halts on validation failure.

## 1. Install dependencies

```bash
python3 -m venv venv
source venv/bin/activate          # Windows: venv\Scripts\activate
pip install -r requirements.txt
```

## 2. Set up your `.env` file

Copy the template and adjust values for your environment:

```bash
cp .env.example .env
```

| Variable            | Purpose                                                        |
|---------------------|------------------------------------------------------------------|
| `SOURCE_DATA_PATH`  | CSV file the pipeline extracts from                              |
| `TARGET_DB_PATH`    | SQLite database file the pipeline loads into                     |
| `TARGET_TABLE_NAME` | Table name in the warehouse                                      |
| `LOG_FILE_PATH`     | Where `pipeline.log` is written                                  |
| `MAX_TEMPERATURE_C` | Upper bound for temperature validation                           |
| `MIN_PRESSURE_PSI` / `MAX_PRESSURE_PSI` | Valid pressure range                         |
| `MAX_HUMIDITY_PCT`  | Upper bound for humidity validation                               |
| `STRICT_VALIDATION` | `true` = halt (exit 1) on failed rules; `false` = warn and continue |

**Never commit your real `.env` file** — it's already in `.gitignore`. Only `.env.example`
should be pushed to GitHub.

## 3. Run the pipeline

```bash
python run_pipeline.py
```

- Try it against `data/clean_sensor_data.csv` (default) — it should complete successfully
  and load 25 rows.
- Point `SOURCE_DATA_PATH` at `data/dirty_sensor_data.csv` to see the quality gate halt
  the pipeline before anything is written to the warehouse.

Every run appends structured logs — start/end timestamps, row counts, per-rule
pass/fail, and any errors — to `pipeline.log`.

## 4. Re-running safely (idempotency)

The `load()` step deletes any existing rows for today's `load_date` before inserting.
Running the pipeline 5 times in one day produces the same end state as running it once —
no duplicate rows, no manual cleanup required.

## 5. Automation

See `automation/cron_entry.txt` for the exact crontab entry used to schedule this
pipeline to run daily at 06:00 via Linux cron.

## Project structure

```
week4_etl_pipeline/
├── run_pipeline.py           # Orchestrates extract -> transform -> validate -> load
├── validation_suite.py       # Great Expectations data quality rules
├── requirements.txt
├── .env.example
├── .gitignore
├── README.md
├── data/
│   ├── clean_sensor_data.csv # Passes all 5 validation rules
│   └── dirty_sensor_data.csv # Intentionally broken — demonstrates the quality gate
├── automation/
│   └── cron_entry.txt        # Proof of the scheduled cron job
└── warehouse/                # Generated at runtime (SQLite DB, gitignored)
```

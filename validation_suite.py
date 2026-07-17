"""
validation_suite.py
--------------------
The "Data Quality Suite" for the Week 4 ETL pipeline, built on Great Expectations.

WHY THIS FILE IS SEPARATE FROM run_pipeline.py:
Keeping validation rules in their own module means the rules can be unit-tested,
version-controlled, and reused by other pipelines without touching the
extract/transform/load logic.

WHAT HAPPENS UNDER THE HOOD (Great Expectations 1.x):
1. A Data Context (`gx.get_context`) is the root object that manages configuration,
   metadata, and results. We use an "ephemeral" context (in-memory, nothing written
   to disk) because this is a lightweight batch pipeline, not a shared GE project.
2. A Data Source + Data Asset tells GE *where the data lives* — here, an in-memory
   pandas DataFrame rather than a database or file GE has to open itself.
3. An Expectation Suite is simply a named, ordered list of "Expectations" — single,
   declarative assertions like "this column must never be null." Each Expectation
   compiles down to a Metric calculation (e.g. null count, min/max) that GE runs
   against the batch.
4. A Validation Definition binds a Batch (the data) to a Suite (the rules).
5. A Checkpoint is the execution unit — it runs one or more Validation Definitions
   and returns a single pass/fail result plus a per-rule breakdown. In production,
   Checkpoints are also where you'd wire up Slack/email alerting on failure.
"""

import great_expectations as gx


# Machine states this factory's PLC (Programmable Logic Controller) is allowed to report.
VALID_MACHINE_STATUSES = ["RUNNING", "IDLE", "MAINTENANCE"]


def build_expectation_suite(max_temperature_c: float, min_pressure_psi: float,
                             max_pressure_psi: float, max_humidity_pct: float) -> gx.ExpectationSuite:
    """
    Defines the 5 required validation rules for the sensor domain.
    Thresholds are injected as parameters so they stay driven by .env config,
    not hardcoded magic numbers.
    """
    suite = gx.ExpectationSuite(name="sensor_quality_suite")

    # Rule 1 — No Null IDs: batch_id is the primary key joining readings back to
    # a production batch. A null batch_id means the row can never be traced.
    suite.add_expectation(
        gx.expectations.ExpectColumnValuesToNotBeNull(column="batch_id")
    )

    # Rule 2 — Temperature must be physically plausible for this equipment.
    suite.add_expectation(
        gx.expectations.ExpectColumnValuesToBeBetween(
            column="temperature_c", min_value=-40, max_value=max_temperature_c
        )
    )

    # Rule 3 — Pressure > 0. Negative pressure readings indicate a faulty sensor,
    # not a real physical state, on this equipment.
    suite.add_expectation(
        gx.expectations.ExpectColumnValuesToBeBetween(
            column="pressure_psi", min_value=min_pressure_psi, max_value=max_pressure_psi,
            strict_min=True
        )
    )

    # Rule 4 — Humidity is a percentage; anything outside 0-100 is a sensor/unit error.
    suite.add_expectation(
        gx.expectations.ExpectColumnValuesToBeBetween(
            column="humidity_pct", min_value=0, max_value=max_humidity_pct
        )
    )

    # Rule 5 — machine_status must be one of the known enum values reported by the PLC.
    suite.add_expectation(
        gx.expectations.ExpectColumnValuesToBeInSet(
            column="machine_status", value_set=VALID_MACHINE_STATUSES
        )
    )

    return suite


def run_validation(df, max_temperature_c: float, min_pressure_psi: float,
                    max_pressure_psi: float, max_humidity_pct: float) -> dict:
    """
    Validates a pandas DataFrame against the sensor quality suite.

    Returns a plain dict (rather than GE's raw result object) so the calling
    code in run_pipeline.py doesn't need to know anything about GE internals:
        {
            "success": bool,
            "results": [ {"expectation": str, "success": bool, "unexpected_count": int}, ... ]
        }
    """
    context = gx.get_context(mode="ephemeral")

    data_source = context.data_sources.add_pandas("sensor_source")
    data_asset = data_source.add_dataframe_asset(name="sensor_asset")
    batch_definition = data_asset.add_batch_definition_whole_dataframe("sensor_batch")

    suite = context.suites.add(
        build_expectation_suite(max_temperature_c, min_pressure_psi, max_pressure_psi, max_humidity_pct)
    )

    validation_definition = context.validation_definitions.add(
        gx.ValidationDefinition(name="sensor_validation", data=batch_definition, suite=suite)
    )

    checkpoint = context.checkpoints.add(
        gx.Checkpoint(name="sensor_checkpoint", validation_definitions=[validation_definition])
    )

    checkpoint_result = checkpoint.run(batch_parameters={"dataframe": df})

    summary = {"success": checkpoint_result.success, "results": []}
    for run_result in checkpoint_result.run_results.values():
        for expectation_result in run_result["results"]:
            config = expectation_result["expectation_config"]
            result_detail = expectation_result.get("result", {})
            summary["results"].append({
                "expectation": config["type"],
                "column": config["kwargs"].get("column"),
                "success": expectation_result["success"],
                "unexpected_count": result_detail.get("unexpected_count", 0),
            })

    return summary

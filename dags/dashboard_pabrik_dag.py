"""Dashboard pabrik: stock_saldo + proyeksi_stok.

Split out of sigma_etl so it runs on its own schedule (08:30 Asia/Jakarta).
Does NOT rebuild KALKULASI.cap_mart_allteam; proyeksi_stok reads the existing
cap_mart_allteam table from BigQuery at ingest time.

    stock_saldo:   stock_saldo_ingest >> stock_saldo_transform >> stock_saldo_load
    proyeksi_stok: proyeksi_ingest    >> proyeksi_transform    >> proyeksi_load

    stock_saldo_load >> proyeksi_ingest  (proyeksi needs SILVER_DB.stock_saldo)
"""

from __future__ import annotations

from datetime import timedelta

import pendulum

try:  # Airflow 3.x
    from airflow.sdk import dag
except ImportError:  # Airflow 2.x
    from airflow.decorators import dag

try:  # copy shared/notify.py from your other project to get failure alerts
    from dashboard_pabrik.shared.notify import on_failure
except ImportError:
    on_failure = None

from dashboard_pabrik.shared.ui_theme import pipeline_task

STOCK_SALDO = "stock_saldo"
PROYEKSI = "proyeksi_stok"
STOCK_SALDO_IF_EXISTS = "replace"
PROYEKSI_IF_EXISTS = "replace"

default_args = {
    "owner": "data-sigma",
    "retries": 5,
    "retry_delay": timedelta(minutes=2),
    "retry_exponential_backoff": True,
    "execution_timeout": timedelta(hours=1),
    "on_failure_callback": on_failure,
}


def _run_date(context: dict) -> str:
    """The run's logical date (ds); falls back to today (Jakarta) for manual runs without one."""
    return context.get("ds") or pendulum.now("Asia/Jakarta").to_date_string()


def _stage_location(
    pipeline: str, run_date: str, prefix_key: str = "clean_prefix", name: str | None = None
) -> tuple[str, str]:
    """(bucket, key) where a task parks its output for the next task.

    Pipelines without an explicit `bucket` in pipeline.yml use the shared
    MINIO_BUCKET default.
    """
    from dashboard_pabrik.shared.config import get_env, load_pipeline_config

    cfg = load_pipeline_config(pipeline)
    suffix = f"/{name}" if name else ""
    bucket = cfg.get("bucket") or get_env("MINIO_BUCKET")
    return bucket, f"{cfg[prefix_key]}/{run_date}{suffix}.parquet"


@dag(
    dag_id="dashboard_pabrik_dag",
    description="Stock saldo + proyeksi stok (dashboard pabrik)",
    schedule="30 8 * * *",
    # Airflow 3 derives the DAG timezone from start_date for a naive cron.
    start_date=pendulum.datetime(2026, 12, 18, tz="Asia/Jakarta"),
    catchup=False,
    max_active_runs=1,
    default_args=default_args,
    tags=["sigma", "dashboard-pabrik", "bigquery"],
    doc_md=__doc__,
)
def dashboard_pabrik_dag():
    # ---------------------------- stock_saldo -------------------------------
    @pipeline_task(STOCK_SALDO)
    def stock_saldo_ingest(**context) -> dict:
        from dashboard_pabrik.pipelines.stock_saldo.ingest import run_ingest
        from dashboard_pabrik.shared.minio_client import get_minio_client, put_parquet

        run_date = _run_date(context)
        client = get_minio_client()
        frames = run_ingest(run_date)
        sizes = {
            name: put_parquet(client, *_stage_location(STOCK_SALDO, run_date, "raw_prefix", name), df)
            for name, df in frames.items()
        }
        return {"run_date": run_date, "rows": {k: len(v) for k, v in frames.items()}, "bytes": sizes}

    @pipeline_task(STOCK_SALDO)
    def stock_saldo_transform(**context) -> dict:
        from dashboard_pabrik.pipelines.stock_saldo.transform import run_transform
        from dashboard_pabrik.shared.minio_client import get_minio_client, get_parquet, put_parquet

        run_date = _run_date(context)
        client = get_minio_client()
        raw = {
            "stock_saldo": get_parquet(client, *_stage_location(STOCK_SALDO, run_date, "raw_prefix", "stock_saldo"))
        }
        frames = run_transform(run_date, raw)
        for name, df in frames.items():
            put_parquet(client, *_stage_location(STOCK_SALDO, run_date, "clean_prefix", name), df)
        return {"run_date": run_date, "rows": {k: len(v) for k, v in frames.items()}}

    @pipeline_task(STOCK_SALDO)
    def stock_saldo_load(**context) -> dict:
        from dashboard_pabrik.pipelines.stock_saldo.load import run_load
        from dashboard_pabrik.shared.minio_client import get_minio_client, get_parquet

        run_date = _run_date(context)
        client = get_minio_client()
        frames = {
            "stock_saldo": get_parquet(client, *_stage_location(STOCK_SALDO, run_date, "clean_prefix", "stock_saldo"))
        }
        return run_load(run_date, frames, if_exists=STOCK_SALDO_IF_EXISTS)

    # ---------------------------- proyeksi_stok -----------------------------
    @pipeline_task(PROYEKSI)
    def proyeksi_ingest(**context) -> dict:
        from dashboard_pabrik.pipelines.proyeksi_stok.ingest import run_ingest
        from dashboard_pabrik.shared.minio_client import get_minio_client, put_parquet

        run_date = _run_date(context)
        client = get_minio_client()
        frames = run_ingest(run_date)
        sizes = {
            name: put_parquet(client, *_stage_location(PROYEKSI, run_date, "raw_prefix", name), df)
            for name, df in frames.items()
        }
        return {"run_date": run_date, "rows": {k: len(v) for k, v in frames.items()}, "bytes": sizes}

    @pipeline_task(PROYEKSI)
    def proyeksi_transform(**context) -> dict:
        from dashboard_pabrik.pipelines.proyeksi_stok.transform import run_transform
        from dashboard_pabrik.shared.minio_client import get_minio_client, get_parquet, put_parquet

        run_date = _run_date(context)
        client = get_minio_client()
        raw = {
            name: get_parquet(client, *_stage_location(PROYEKSI, run_date, "raw_prefix", name))
            for name in ("jual", "stok")
        }
        frames = run_transform(run_date, raw)
        for name, df in frames.items():
            put_parquet(client, *_stage_location(PROYEKSI, run_date, "clean_prefix", name), df)
        return {"run_date": run_date, "rows": {k: len(v) for k, v in frames.items()}}

    @pipeline_task(PROYEKSI)
    def proyeksi_load(**context) -> dict:
        from dashboard_pabrik.pipelines.proyeksi_stok.load import run_load
        from dashboard_pabrik.shared.config import load_pipeline_config
        from dashboard_pabrik.shared.minio_client import get_minio_client, get_parquet

        run_date = _run_date(context)
        client = get_minio_client()
        tables = load_pipeline_config(PROYEKSI)["target_tables"]
        frames = {
            table: get_parquet(client, *_stage_location(PROYEKSI, run_date, "clean_prefix", table))
            for table in tables.values()
        }
        return run_load(run_date, frames, if_exists=PROYEKSI_IF_EXISTS)

    # ----------------------------- dependencies -----------------------------
    ss_ingest, ss_transform, ss_load = stock_saldo_ingest(), stock_saldo_transform(), stock_saldo_load()
    p_ingest, p_transform, p_load = proyeksi_ingest(), proyeksi_transform(), proyeksi_load()

    ss_ingest >> ss_transform >> ss_load
    p_ingest >> p_transform >> p_load
    ss_load >> p_ingest  # proyeksi needs SILVER_DB.stock_saldo (and reads existing KALKULASI.cap_mart_allteam from BQ)


dashboard_pabrik_dag()

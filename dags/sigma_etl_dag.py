"""Sigma ETL: one DAG for all pipelines.

Each pipeline is a chain of tasks: <name>_ingest >> <name>_transform >> <name>_load.
Dependencies between pipelines are added with >> between their tasks.

    data_sales:          sales_ingest >> sales_transform >> sales_load
    customer_formatting: customer_ingest >> customer_transform >> customer_load
    membership_program:  membership_ingest >> membership_transform >> membership_load

Cross-pipeline handoff:

    sales_load >> customer_ingest      (customer_formatting reads the table data_sales loads)
    customer_load >> membership_ingest (membership reads the table customer_formatting loads)

Tasks never pass DataFrames to each other. Ingest writes to MinIO, transform reads
from MinIO and parks the clean table in MinIO, load reads that table and sends it to
BigQuery. Only small summary dicts go through XCom.

Heavy imports happen inside the tasks so the scheduler parses this file quickly.
"""

from __future__ import annotations

from datetime import timedelta

import pendulum
from airflow.timetables.trigger import MultipleCronTriggerTimetable

try:  # Airflow 3.x
    from airflow.sdk import dag
except ImportError:  # Airflow 2.x
    from airflow.decorators import dag

try:  # copy shared/notify.py from your other project to get failure alerts
    from shared.notify import on_failure
except ImportError:
    on_failure = None

from shared.ui_theme import pipeline_task
from shared.assets import BIAYA_TRANSFORM_DONE, SALES_LOAD_DONE

SALES = "data_sales"
CUSTOMER = "customer_formatting"
MEMBERSHIP = "membership_program"
KELUHAN = "keluhan_customer"
MEMBERSHIP_STAGE1 = "stage1"  # loaded on its own so keluhan_customer doesn't wait for the rest
BIAYA = "biaya_iklan"
CAP_MART = "cap_mart_allteam"
# if_exists is chosen here by the DAG, not inside the pipeline code
SALES_IF_EXISTS = "replace"
CUSTOMER_IF_EXISTS = "replace"
MEMBERSHIP_IF_EXISTS = "replace"
KELUHAN_IF_EXISTS = "replace"
BIAYA_IF_EXISTS = "replace"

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
    MINIO_BUCKET default (e.g. customer_formatting, keluhan_customer, biaya_iklan).
    """
    from shared.config import get_env, load_pipeline_config

    cfg = load_pipeline_config(pipeline)
    suffix = f"/{name}" if name else ""
    bucket = cfg.get("bucket") or get_env("MINIO_BUCKET")
    return bucket, f"{cfg[prefix_key]}/{run_date}{suffix}.parquet"


def _membership_tables(cfg: dict) -> list[str]:
    """Every table membership_program stages, in write order."""
    return [spec["target_table"] for spec in cfg["sheets"]] + [cfg["sales_target_table"]]

def _membership_clean_frames(run_date: str, tables: list[str]) -> dict:
    from shared.minio_client import get_minio_client, get_parquet

    client = get_minio_client()
    return {
        t: get_parquet(client, *_stage_location(MEMBERSHIP, run_date, "clean_prefix", t))
        for t in tables
    }

def _keluhan_tables(cfg: dict) -> list[str]:
    return [cfg[k] for k in ("target_table", "target_table_profil", "target_table_aktivitas") if cfg.get(k)]


def _biaya_source_tables(cfg: dict) -> list[str]:
    return [spec["target_table"] for spec in cfg["sources"]]


def _biaya_tables(cfg: dict) -> list[str]:
    return _biaya_source_tables(cfg) + list(cfg.get("derived_tables") or [])


@dag(
    dag_id="sigma_etl",
    description="Pipeline-scoped Sheets/MinIO/BigQuery ETL",
    # schedule=None,
    schedule=MultipleCronTriggerTimetable(
        "15 9 * * 2-6",  # Tue-Sat 09:30 Asia/Jakarta
        "0 10 * * 1",    # Mon    10:00 Asia/Jakarta
        timezone="Asia/Jakarta",
    ),
    # Airflow 3 derives the DAG timezone from start_date for a naive cron.
    start_date=pendulum.datetime(2026, 12, 18, tz="Asia/Jakarta"),
    catchup=False,
    max_active_runs=1,
    default_args=default_args,
    tags=["sigma", "etl", "bigquery"],
    doc_md=__doc__,
)
def sigma_etl():
    # ---------------------------- data_sales ----------------------------
    @pipeline_task(SALES)
    def sales_ingest(**context) -> dict:
        from pipelines.data_sales.ingest import sync_sheets_to_minio

        return sync_sheets_to_minio(_run_date(context))

    @pipeline_task(SALES)
    def sales_transform(**context) -> dict:
        from pipelines.data_sales.transform import run_transform
        from shared.minio_client import get_minio_client, put_parquet

        run_date = _run_date(context)
        df = run_transform(run_date)  # raw_data=None -> reads MinIO
        bucket, key = _stage_location(SALES, run_date)
        size = put_parquet(get_minio_client(), bucket, key, df)
        return {"run_date": run_date, "rows": len(df), "staged": f"{bucket}/{key}", "bytes": size}

    @pipeline_task(SALES, outlets=[SALES_LOAD_DONE])  # Testing Tracking and triggering other dag
    def sales_load(**context) -> dict:
        from pipelines.data_sales.load import run_load
        from shared.minio_client import get_minio_client, get_parquet

        run_date = _run_date(context)
        bucket, key = _stage_location(SALES, run_date)
        df = get_parquet(get_minio_client(), bucket, key)
        return run_load(run_date, df, if_exists=SALES_IF_EXISTS)

    # ------------------------- customer_formatting -------------------------
    @pipeline_task(CUSTOMER)
    def customer_ingest(**context) -> dict:
        from pipelines.customer_formatting.ingest import run_ingest
        from shared.minio_client import get_minio_client, put_parquet

        run_date = _run_date(context)
        df = run_ingest(run_date)  # BigQuery -> DataFrame
        bucket, key = _stage_location(CUSTOMER, run_date, "raw_prefix")
        size = put_parquet(get_minio_client(), bucket, key, df)
        return {"run_date": run_date, "rows": len(df), "staged": f"{bucket}/{key}", "bytes": size}

    @pipeline_task(CUSTOMER)
    def customer_transform(**context) -> dict:
        from pipelines.customer_formatting.transform import run_transform
        from shared.minio_client import get_minio_client, get_parquet, put_parquet

        run_date = _run_date(context)
        client = get_minio_client()
        raw = get_parquet(client, *_stage_location(CUSTOMER, run_date, "raw_prefix"))
        frames = run_transform(run_date, raw_data=raw)
        for table, df in frames.items():
            put_parquet(client, *_stage_location(CUSTOMER, run_date, "clean_prefix", table), df)
        return {"run_date": run_date, "rows": {table: len(df) for table, df in frames.items()}}

    @pipeline_task(CUSTOMER)
    def customer_load(**context) -> dict:
        from pipelines.customer_formatting.load import run_load
        from shared.config import load_pipeline_config
        from shared.minio_client import get_minio_client, get_parquet

        run_date = _run_date(context)
        cfg = load_pipeline_config(CUSTOMER)
        client = get_minio_client()
        frames = {
            table: get_parquet(client, *_stage_location(CUSTOMER, run_date, "clean_prefix", table))
            for table in (cfg["target_table"], cfg["target_table_unfiltered"])
        }
        return run_load(run_date, frames, if_exists=CUSTOMER_IF_EXISTS)

    # -------------------------- membership_program --------------------------
    @pipeline_task(MEMBERSHIP)
    def membership_ingest(**context) -> dict:
        from pipelines.membership_program.ingest import run_ingest, write_raw_archive
        from shared.minio_client import get_minio_client, put_parquet

        run_date = _run_date(context)
        client = get_minio_client()
        frames = run_ingest(run_date)  # Sheets stages/email + configured sales source
        sizes = {
            table: put_parquet(client, *_stage_location(MEMBERSHIP, run_date, "raw_prefix", table), df)
            for table, df in frames.items()
        }

        # Backup is best-effort: retry once, then continue production anyway.
        archive = {"run_date": run_date, "archive": {}}
        for attempt in range(1, 3):
            try:
                archive = write_raw_archive(run_date, frames, client)
                break
            except Exception as exc:
                if attempt == 1:
                    print(f"[ARCHIVE][WARNING] backup gagal ({exc}); retry 1/1...")
                else:
                    print(
                        f"[ARCHIVE][WARNING] backup gagal lagi ({exc}); "
                        "produksi lanjut tanpa backup"
                    )
                    archive = {"run_date": run_date, "archive": {"error": str(exc)}}

        return {
            "run_date": run_date,
            "rows": {table: len(df) for table, df in frames.items()},
            "bytes": sizes,
            "archive": archive["archive"],
        }

    @pipeline_task(MEMBERSHIP)
    def membership_transform(**context) -> dict:
        from pipelines.membership_program.transform import run_transform
        from shared.config import load_pipeline_config
        from shared.minio_client import get_minio_client, get_parquet, put_parquet

        run_date = _run_date(context)
        cfg = load_pipeline_config(MEMBERSHIP)
        client = get_minio_client()
        raw = {
            table: get_parquet(client, *_stage_location(MEMBERSHIP, run_date, "raw_prefix", table))
            for table in _membership_tables(cfg)
        }
        frames = run_transform(run_date, raw_frames=raw)
        for table, df in frames.items():
            put_parquet(client, *_stage_location(MEMBERSHIP, run_date, "clean_prefix", table), df)
        return {"run_date": run_date, "rows": {table: len(df) for table, df in frames.items()}}

    @pipeline_task(MEMBERSHIP)
    def membership_load_stage1(**context) -> dict:
        from pipelines.membership_program.load import run_load

        run_date = _run_date(context)
        frames = _membership_clean_frames(run_date, [MEMBERSHIP_STAGE1])
        return run_load(run_date, frames, if_exists=MEMBERSHIP_IF_EXISTS)

    @pipeline_task(MEMBERSHIP)
    def membership_load_rest(**context) -> dict:
        from pipelines.membership_program.load import run_load
        from shared.config import load_pipeline_config

        run_date = _run_date(context)
        tables = [
            t for t in _membership_tables(load_pipeline_config(MEMBERSHIP))
            if t != MEMBERSHIP_STAGE1
        ]
        return run_load(run_date, _membership_clean_frames(run_date, tables), if_exists=MEMBERSHIP_IF_EXISTS)

    # --------------------------- keluhan_customer ---------------------------
    @pipeline_task(KELUHAN)
    def keluhan_ingest(**context) -> dict:
        from pipelines.keluhan_customer.ingest import run_ingest
        from shared.minio_client import get_minio_client, put_parquet

        run_date = _run_date(context)
        df = run_ingest(run_date)
        bucket, key = _stage_location(KELUHAN, run_date, "raw_prefix")
        size = put_parquet(get_minio_client(), bucket, key, df)
        return {"run_date": run_date, "rows": len(df), "staged": f"{bucket}/{key}", "bytes": size}

    @pipeline_task(KELUHAN)
    def keluhan_transform(**context) -> dict:
        from pipelines.keluhan_customer.transform import run_transform
        from shared.minio_client import get_minio_client, get_parquet, put_parquet

        run_date = _run_date(context)
        client = get_minio_client()
        raw = get_parquet(client, *_stage_location(KELUHAN, run_date, "raw_prefix"))
        frames = run_transform(run_date, raw_data=raw)
        for table, df in frames.items():
            put_parquet(client, *_stage_location(KELUHAN, run_date, "clean_prefix", table), df)
        return {"run_date": run_date, "rows": {t: len(df) for t, df in frames.items()}}

    @pipeline_task(KELUHAN)
    def keluhan_load(**context) -> dict:
        from pipelines.keluhan_customer.load import run_load
        from shared.config import load_pipeline_config
        from shared.minio_client import get_minio_client, get_parquet

        run_date = _run_date(context)
        tables = _keluhan_tables(load_pipeline_config(KELUHAN))
        frames = {
            t: get_parquet(get_minio_client(), *_stage_location(KELUHAN, run_date, "clean_prefix", t))
            for t in tables
        }
        return run_load(run_date, frames, if_exists=KELUHAN_IF_EXISTS)

    # ----------------------------- biaya_iklan -----------------------------
    @pipeline_task(BIAYA)
    def biaya_ingest(**context) -> dict:
        from pipelines.biaya_iklan.ingest import run_ingest
        from shared.minio_client import get_minio_client, put_parquet

        run_date = _run_date(context)
        client = get_minio_client()
        frames = run_ingest(run_date)
        sizes = {
            t: put_parquet(client, *_stage_location(BIAYA, run_date, "raw_prefix", t), df)
            for t, df in frames.items()
        }
        return {"run_date": run_date, "rows": {t: len(df) for t, df in frames.items()}, "bytes": sizes}

    @pipeline_task(BIAYA, outlets=[BIAYA_TRANSFORM_DONE])  # Testing Tracking and triggering other dag
    def biaya_transform(**context) -> dict:
        from pipelines.biaya_iklan.transform import run_transform
        from shared.config import load_pipeline_config
        from shared.minio_client import get_minio_client, get_parquet, put_parquet

        run_date = _run_date(context)
        client = get_minio_client()
        tables = _biaya_source_tables(load_pipeline_config(BIAYA))
        raw = {t: get_parquet(client, *_stage_location(BIAYA, run_date, "raw_prefix", t)) for t in tables}
        frames = run_transform(run_date, raw_frames=raw)
        for t, df in frames.items():
            put_parquet(client, *_stage_location(BIAYA, run_date, "clean_prefix", t), df)
        return {"run_date": run_date, "rows": {t: len(df) for t, df in frames.items()}}

    @pipeline_task(BIAYA)
    def biaya_backup(**context) -> dict:
        from pipelines.biaya_iklan.backup import run_backup
        from shared.config import load_pipeline_config
        from shared.minio_client import get_minio_client, get_parquet

        run_date = _run_date(context)
        client = get_minio_client()
        tables = _biaya_tables(load_pipeline_config(BIAYA))
        frames = {
            t: get_parquet(client, *_stage_location(BIAYA, run_date, "clean_prefix", t))
            for t in tables
        }

        # Backup is best-effort: retry once, then continue production anyway.
        for attempt in range(1, 3):
            try:
                return run_backup(run_date, frames, client)
            except Exception as exc:
                if attempt == 1:
                    print(f"[BACKUP][WARNING] backup gagal ({exc}); retry 1/1...")
                else:
                    print(
                        f"[BACKUP][WARNING] backup gagal lagi ({exc}); "
                        "produksi lanjut tanpa backup"
                    )
                    return {"run_date": run_date, "backup": {"error": str(exc)}}

    @pipeline_task(BIAYA)
    def biaya_load(**context) -> dict:
        from pipelines.biaya_iklan.load import run_load
        from shared.config import load_pipeline_config
        from shared.minio_client import get_minio_client, get_parquet

        run_date = _run_date(context)
        client = get_minio_client()
        tables = _biaya_tables(load_pipeline_config(BIAYA))
        frames = {t: get_parquet(client, *_stage_location(BIAYA, run_date, "clean_prefix", t)) for t in tables}
        return run_load(run_date, frames, if_exists=BIAYA_IF_EXISTS)

    # -------------------------- cap_mart_allteam (BQ SQL) -------------------
    @pipeline_task(CAP_MART)
    def cap_mart_allteam_build(**context) -> dict:
        from pipelines.cap_mart_allteam.build import run_build

        return run_build(_run_date(context))

    # ----------------------------- dependencies -----------------------------
    s_ingest, s_transform, s_load = sales_ingest(), sales_transform(), sales_load()
    c_ingest, c_transform, c_load = customer_ingest(), customer_transform(), customer_load()
    m_ingest, m_transform = membership_ingest(), membership_transform()
    m_load_stage1, m_load_rest = membership_load_stage1(), membership_load_rest()
    k_ingest, k_transform, k_load = keluhan_ingest(), keluhan_transform(), keluhan_load()
    b_ingest, b_transform, b_backup, b_load = (
        biaya_ingest(), biaya_transform(), biaya_backup(), biaya_load()
    )
    mart = cap_mart_allteam_build()

    s_ingest >> s_transform >> s_load
    c_ingest >> c_transform >> c_load
    m_ingest >> m_transform >> [m_load_stage1, m_load_rest]
    k_ingest >> k_transform >> k_load
    b_ingest >> b_transform >> [b_backup, b_load]

    s_load >> c_ingest  # customer_formatting reads what data_sales just loaded
    c_load >> m_ingest  # membership_program reads trns_cust that customer_formatting loads
    m_load_stage1 >> k_ingest  # keluhan_customer only needs MEMBERSHIP.stage1
    [s_load, b_load] >> mart  # cap_mart_allteam needs DATABASE_SALES.ALL + biaya_iklan_tim

sigma_etl()
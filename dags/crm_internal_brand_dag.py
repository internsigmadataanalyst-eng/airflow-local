"""CRM Internal Brand ETL: one DAG for all pipelines.

Pipelines (all included, wired by dependency):
    01 master_customer_internal_brand  (incremental master per brand)
    02.1 distribute_customer_tmb
    02.2 distribute_customer_ftm
    03 blasting_schedule_internal_brand
    04 export_blasting_tmb
    05 clustering_customer_internal_brand

Wiring:
    master_customer_load >> [distribute_tmb_ingest, distribute_ftm_ingest]
    [distribute_tmb_load, distribute_ftm_load] >> blasting_schedule_ingest >> ... >> blasting_schedule_load >> export_blasting_tmb_ingest
    [distribute_tmb_load, distribute_ftm_load] >> clustering_ingest

Tasks never pass DataFrames to each other. Ingest writes to MinIO, transform reads
from MinIO and parks the clean table in MinIO, load reads that table and writes to
the same Google Sheets / local outputs as the source project (1:1 output).
Only small summary dicts go through XCom.
"""
from __future__ import annotations

from datetime import timedelta

import pendulum
from airflow.timetables.trigger import MultipleCronTriggerTimetable

try:  # Airflow 3.x
    from airflow.sdk import dag
except ImportError:  # Airflow 2.x
    from airflow.decorators import dag

try:
    from crm_shared.notify import on_failure
except ImportError:
    on_failure = None

from crm_shared.ui_theme import pipeline_task
from crm_shared.assets import MASTER_CUSTOMER_LOAD_DONE, DISTRIBUTE_TMB_LOAD_DONE, DISTRIBUTE_FTM_LOAD_DONE

MASTER = "master_customer_internal_brand"
DIST_TMB = "distribute_customer_tmb"
DIST_FTM = "distribute_customer_ftm"
BLASTING = "blasting_schedule_internal_brand"
EXPORT_TMB = "export_blasting_tmb"
CLUSTERING = "clustering_customer_internal_brand"

default_args = {
    "owner": "crm",
    "retries": 2,
    "retry_delay": timedelta(minutes=2),
    "retry_exponential_backoff": True,
    "execution_timeout": timedelta(hours=1),
    "on_failure_callback": on_failure,
}


def _run_date(context: dict) -> str:
    """The run's logical date (ds); falls back to today (Jakarta) for manual runs without one."""
    return context.get("ds") or pendulum.now("Asia/Jakarta").to_date_string()


def _stage_location(pipeline: str, run_date: str, prefix_key: str = "clean_prefix", name: str | None = None) -> tuple[str, str]:
    """(bucket, key) where a task parks its output for the next task."""
    from crm_shared.config import get_env, load_pipeline_config

    cfg = load_pipeline_config(pipeline)
    suffix = f"/{name}" if name else ""
    bucket = cfg.get("bucket") or get_env("MINIO_BUCKET")
    return bucket, f"{cfg[prefix_key]}/{run_date}{suffix}.parquet"


def _put_frames(pipeline: str, run_date: str, prefix_key: str, frames: dict) -> dict:
    from crm_shared.minio_client import get_minio_client, put_parquet

    client = get_minio_client()
    sizes = {}
    for name, df in frames.items():
        bucket, key = _stage_location(pipeline, run_date, prefix_key, name)
        sizes[name] = put_parquet(client, bucket, key, df)
    return sizes


def _get_frames(pipeline: str, run_date: str, prefix_key: str, names: list[str]) -> dict:
    from crm_shared.minio_client import get_minio_client, get_parquet

    client = get_minio_client()
    return {
        name: get_parquet(client, *_stage_location(pipeline, run_date, prefix_key, name))
        for name in names
    }


@dag(
    dag_id="crm_internal_brand_etl",
    description="CRM internal-brand ETL (Sheets -> MinIO staging -> Sheets/files)",
    # schedule=None,
    schedule=MultipleCronTriggerTimetable(
        "0 10 * * 2-6",   # Tue-Sat 10:00 Asia/Jakarta
        "30 10 * * 1",    # Mon    10:30 Asia/Jakarta
        timezone="Asia/Jakarta",
    ),
    start_date=pendulum.datetime(2026, 12, 17, tz="Asia/Jakarta"),
    catchup=False,
    max_active_runs=1,
    default_args=default_args,
    tags=["crm", "internal-brand", "etl", "sheets"],
    doc_md=__doc__,
)
def crm_internal_brand_etl():
    # -------------------- 01 master_customer_internal_brand --------------------
    @pipeline_task(MASTER)
    def master_customer_ingest(**context) -> dict:
        from pipelines.master_customer_internal_brand.ingest import run_ingest

        run_date = _run_date(context)
        frames = run_ingest(run_date)
        sizes = _put_frames(MASTER, run_date, "raw_prefix", frames)
        return {"run_date": run_date, "rows": {k: len(v) for k, v in frames.items()}, "bytes": sizes}

    @pipeline_task(MASTER)
    def master_customer_transform(**context) -> dict:
        from pipelines.master_customer_internal_brand.transform import run_transform

        run_date = _run_date(context)
        raw = _get_frames(MASTER, run_date, "raw_prefix", ["sales_incremental", "master_tmb", "master_ftm"])
        frames = run_transform(run_date, raw_frames=raw)
        if frames:
            _put_frames(MASTER, run_date, "clean_prefix", frames)
        return {"run_date": run_date, "rows": {k: len(v) for k, v in frames.items()}}

    @pipeline_task(MASTER, outlets=[MASTER_CUSTOMER_LOAD_DONE])
    def master_customer_load(**context) -> dict:
        from pipelines.master_customer_internal_brand.load import run_load

        run_date = _run_date(context)
        # load may be no-op if no incremental updates
        try:
            frames = _get_frames(MASTER, run_date, "clean_prefix", ["master_tmb", "master_ftm"])
        except Exception:
            frames = {}
        # keep only non-empty frames that were actually staged
        frames = {k: v for k, v in frames.items() if v is not None}
        # if nothing was staged, transform returned empty -> no upload
        # but _get_frames will fail when missing; handled above
        if not frames:
            # check if transform produced nothing by looking for staged objects
            from crm_shared.minio_client import get_minio_client, object_exists
            client = get_minio_client()
            existing = {}
            for name in ["master_tmb", "master_ftm"]:
                bucket, key = _stage_location(MASTER, run_date, "clean_prefix", name)
                if object_exists(client, bucket, key):
                    from crm_shared.minio_client import get_parquet
                    existing[name] = get_parquet(client, bucket, key)
            frames = existing
        return run_load(run_date, frames)

    # ----------------------- 02.1 distribute_customer_tmb -----------------------
    @pipeline_task(DIST_TMB)
    def distribute_tmb_ingest(**context) -> dict:
        from pipelines.distribute_customer_tmb.ingest import run_ingest

        run_date = _run_date(context)
        frames = run_ingest(run_date)
        sizes = _put_frames(DIST_TMB, run_date, "raw_prefix", frames)
        return {"run_date": run_date, "rows": {k: len(v) for k, v in frames.items()}, "bytes": sizes}

    @pipeline_task(DIST_TMB)
    def distribute_tmb_transform(**context) -> dict:
        from pipelines.distribute_customer_tmb.transform import run_transform
        from crm_shared.minio_client import get_minio_client, put_parquet

        run_date = _run_date(context)
        raw = _get_frames(DIST_TMB, run_date, "raw_prefix", ["master", "customer", "index_table"])
        df = run_transform(run_date, raw)
        bucket, key = _stage_location(DIST_TMB, run_date)
        size = put_parquet(get_minio_client(), bucket, key, df)
        return {"run_date": run_date, "rows": len(df), "staged": f"{bucket}/{key}", "bytes": size}

    @pipeline_task(DIST_TMB, outlets=[DISTRIBUTE_TMB_LOAD_DONE])
    def distribute_tmb_load(**context) -> dict:
        from pipelines.distribute_customer_tmb.load import run_load
        from crm_shared.minio_client import get_minio_client, get_parquet

        run_date = _run_date(context)
        bucket, key = _stage_location(DIST_TMB, run_date)
        df = get_parquet(get_minio_client(), bucket, key)
        return run_load(run_date, df)

    # ----------------------- 02.2 distribute_customer_ftm -----------------------
    @pipeline_task(DIST_FTM)
    def distribute_ftm_ingest(**context) -> dict:
        from pipelines.distribute_customer_ftm.ingest import run_ingest

        run_date = _run_date(context)
        frames = run_ingest(run_date)
        sizes = _put_frames(DIST_FTM, run_date, "raw_prefix", frames)
        return {"run_date": run_date, "rows": {k: len(v) for k, v in frames.items()}, "bytes": sizes}

    @pipeline_task(DIST_FTM)
    def distribute_ftm_transform(**context) -> dict:
        from pipelines.distribute_customer_ftm.transform import run_transform
        from crm_shared.minio_client import get_minio_client, put_parquet

        run_date = _run_date(context)
        raw = _get_frames(DIST_FTM, run_date, "raw_prefix", ["master", "customer", "index_table"])
        df = run_transform(run_date, raw)
        bucket, key = _stage_location(DIST_FTM, run_date)
        size = put_parquet(get_minio_client(), bucket, key, df)
        return {"run_date": run_date, "rows": len(df), "staged": f"{bucket}/{key}", "bytes": size}

    @pipeline_task(DIST_FTM, outlets=[DISTRIBUTE_FTM_LOAD_DONE])
    def distribute_ftm_load(**context) -> dict:
        from pipelines.distribute_customer_ftm.load import run_load
        from crm_shared.minio_client import get_minio_client, get_parquet

        run_date = _run_date(context)
        bucket, key = _stage_location(DIST_FTM, run_date)
        df = get_parquet(get_minio_client(), bucket, key)
        return run_load(run_date, df)

    # -------------------- 03 blasting_schedule_internal_brand --------------------
    @pipeline_task(BLASTING)
    def blasting_schedule_ingest(**context) -> dict:
        from pipelines.blasting_schedule_internal_brand.ingest import run_ingest

        run_date = _run_date(context)
        frames = run_ingest(run_date)
        sizes = _put_frames(BLASTING, run_date, "raw_prefix", frames)
        return {"run_date": run_date, "rows": {k: len(v) for k, v in frames.items()}, "bytes": sizes}

    @pipeline_task(BLASTING)
    def blasting_schedule_transform(**context) -> dict:
        from pipelines.blasting_schedule_internal_brand.transform import run_transform

        run_date = _run_date(context)
        raw = _get_frames(
            BLASTING, run_date, "raw_prefix",
            ["customer_tmb", "customer_ftm", "index_schedule_tmb", "index_schedule_ftm", "index_table", "sales_1", "sales_2", "sales_3"],
        )
        frames = run_transform(run_date, raw)
        if frames:
            _put_frames(BLASTING, run_date, "clean_prefix", frames)
        return {"run_date": run_date, "rows": {k: len(v) for k, v in frames.items()}}

    @pipeline_task(BLASTING)
    def blasting_schedule_load(**context) -> dict:
        from pipelines.blasting_schedule_internal_brand.load import run_load
        from crm_shared.minio_client import get_minio_client, object_exists, get_parquet

        run_date = _run_date(context)
        client = get_minio_client()
        frames = {}
        for name in ["blasting_schedule_tmb", "blasting_schedule_ftm"]:
            bucket, key = _stage_location(BLASTING, run_date, "clean_prefix", name)
            if object_exists(client, bucket, key):
                frames[name] = get_parquet(client, bucket, key)
        return run_load(run_date, frames)

    # ------------------------- 04 export_blasting_tmb -------------------------
    @pipeline_task(EXPORT_TMB)
    def export_blasting_tmb_ingest(**context) -> dict:
        from pipelines.export_blasting_tmb.ingest import run_ingest

        run_date = _run_date(context)
        frames = run_ingest(run_date)
        sizes = _put_frames(EXPORT_TMB, run_date, "raw_prefix", frames)
        return {"run_date": run_date, "rows": {k: len(v) for k, v in frames.items()}, "bytes": sizes}

    @pipeline_task(EXPORT_TMB)
    def export_blasting_tmb_transform(**context) -> dict:
        from pipelines.export_blasting_tmb.transform import run_transform
        from crm_shared.minio_client import get_minio_client, put_parquet

        run_date = _run_date(context)
        raw = _get_frames(EXPORT_TMB, run_date, "raw_prefix", ["schedule", "index", "cwr_raw"])
        df = run_transform(run_date, raw)
        bucket, key = _stage_location(EXPORT_TMB, run_date)
        size = put_parquet(get_minio_client(), bucket, key, df)
        return {"run_date": run_date, "rows": len(df), "staged": f"{bucket}/{key}", "bytes": size}

    @pipeline_task(EXPORT_TMB)
    def export_blasting_tmb_load(**context) -> dict:
        from pipelines.export_blasting_tmb.load import run_load
        from crm_shared.minio_client import get_minio_client, get_parquet

        run_date = _run_date(context)
        bucket, key = _stage_location(EXPORT_TMB, run_date)
        df = get_parquet(get_minio_client(), bucket, key)
        return run_load(run_date, df)

    # -------------------- 05 clustering_customer_internal_brand --------------------
    @pipeline_task(CLUSTERING)
    def clustering_ingest(**context) -> dict:
        from pipelines.clustering_customer_internal_brand.ingest import run_ingest

        run_date = _run_date(context)
        frames = run_ingest(run_date)
        sizes = _put_frames(CLUSTERING, run_date, "raw_prefix", frames)
        return {"run_date": run_date, "rows": {k: len(v) for k, v in frames.items()}, "bytes": sizes}

    @pipeline_task(CLUSTERING)
    def clustering_transform(**context) -> dict:
        from pipelines.clustering_customer_internal_brand.transform import run_transform

        run_date = _run_date(context)
        raw = _get_frames(CLUSTERING, run_date, "raw_prefix", ["customer_tmb", "customer_ftm"])
        frames = run_transform(run_date, raw)
        if frames:
            _put_frames(CLUSTERING, run_date, "clean_prefix", frames)
        return {"run_date": run_date, "rows": {k: len(v) for k, v in frames.items()}}

    @pipeline_task(CLUSTERING)
    def clustering_load(**context) -> dict:
        from pipelines.clustering_customer_internal_brand.load import run_load
        from crm_shared.minio_client import get_minio_client, object_exists, get_parquet

        run_date = _run_date(context)
        client = get_minio_client()
        frames = {}
        for name in ["clustering_tmb", "clustering_ftm"]:
            bucket, key = _stage_location(CLUSTERING, run_date, "clean_prefix", name)
            if object_exists(client, bucket, key):
                frames[name] = get_parquet(client, bucket, key)
        return run_load(run_date, frames)

    # Wiring
    m_ing = master_customer_ingest()
    m_tr = master_customer_transform()
    m_ld = master_customer_load()
    m_ing >> m_tr >> m_ld

    tmb_ing = distribute_tmb_ingest()
    tmb_tr = distribute_tmb_transform()
    tmb_ld = distribute_tmb_load()
    tmb_ing >> tmb_tr >> tmb_ld

    ftm_ing = distribute_ftm_ingest()
    ftm_tr = distribute_ftm_transform()
    ftm_ld = distribute_ftm_load()
    ftm_ing >> ftm_tr >> ftm_ld

    m_ld >> [tmb_ing, ftm_ing]

    b_ing = blasting_schedule_ingest()
    b_tr = blasting_schedule_transform()
    b_ld = blasting_schedule_load()
    b_ing >> b_tr >> b_ld
    [tmb_ld, ftm_ld] >> b_ing

    e_ing = export_blasting_tmb_ingest()
    e_tr = export_blasting_tmb_transform()
    e_ld = export_blasting_tmb_load()
    e_ing >> e_tr >> e_ld
    b_ld >> e_ing

    c_ing = clustering_ingest()
    c_tr = clustering_transform()
    c_ld = clustering_load()
    c_ing >> c_tr >> c_ld
    [tmb_ld, ftm_ld] >> c_ing


crm_internal_brand_etl()

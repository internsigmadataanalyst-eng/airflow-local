"""DAG 3 (secondary): starts when the tracked upstream tasks finish, then prints a status.

Tracked sources -- edit SOURCES below. Both point at sigma_etl for now (DAG 2 is a placeholder):

    dag_1   sigma_etl . sales_load       pipeline data_sales
    dag_2   sigma_etl . biaya_transform  pipeline biaya_iklan   (placeholder: same DAG id as DAG 1)

How it is triggered
    Each tracked task in the producer DAG lists an Asset in `outlets` (see shared/assets.py).
    Airflow marks the asset as updated when that task succeeds, and this DAG is scheduled on
    the assets:
        RUN_WHEN = "any"  -> runs when either source finished since DAG 3's previous run
        RUN_WHEN = "all"  -> runs only when both sources finished
    Airflow keeps the updates DAG 3 has not consumed yet, so a source that finishes while DAG 3
    is running is picked up by the next run. No watermark table is needed.

What it prints
    READY      = the source finished since DAG 3's previous run
    NOT READY  = it did not (yet)
    and a summary line: which DAG/pipeline is ready, which is still waiting, or that both are done.

Needs Airflow 3 (airflow.sdk.Asset).
"""

from __future__ import annotations

import operator
from datetime import datetime, timedelta
from functools import reduce
from zoneinfo import ZoneInfo

import pendulum
from airflow.sdk import dag, task

try:  # copy shared/notify.py from your other project to get failure alerts
    from shared.notify import on_failure
except ImportError:
    on_failure = None

from shared.assets import BIAYA_TRANSFORM_DONE, SALES_LOAD_DONE

# --- configure this ------------------------------------------------------------
RUN_WHEN = "any"  # "any" = either source is enough, "all" = wait for both

SOURCES: dict[str, dict] = {
    "dag_1": {
        "label": "DAG 1",
        "dag_id": "sigma_etl",
        "task_id": "sales_load",  # Airflow task id (check: airflow tasks list sigma_etl)
        "pipeline": "data_sales",
        "asset": SALES_LOAD_DONE,
    },
    "dag_2": {
        "label": "DAG 2",
        "dag_id": "sigma_etl",  # placeholder: same DAG id as DAG 1 for now
        "task_id": "biaya_transform",
        "pipeline": "biaya_iklan",
        "asset": BIAYA_TRANSFORM_DONE,
    },
}
# -------------------------------------------------------------------------------

JAKARTA = ZoneInfo("Asia/Jakarta")

default_args = {
    "owner": "data-sigma",
    "retries": 1,
    "retry_delay": timedelta(minutes=2),
    "on_failure_callback": on_failure,
}


# ---- status logic (plain Python, no Airflow needed) ----------------------------
def _ids(obj) -> set[str]:
    """Every name an asset (or an events-dict key) can go by: str(obj), .uri, .name."""
    names = {str(obj)}
    for attr in ("uri", "name"):
        value = getattr(obj, attr, None)
        if value:
            names.add(str(value))
    return names


def _field(obj, *names):
    """First non-None attribute / dict key among `names` (None if obj is None)."""
    for name in names:
        value = obj.get(name) if isinstance(obj, dict) else getattr(obj, name, None)
        if value is not None:
            return value
    return None


def _fmt_ts(ts) -> str:
    if ts is None:
        return "time unknown"
    try:
        if isinstance(ts, str):
            ts = datetime.fromisoformat(ts)
        return ts.astimezone(JAKARTA).strftime("%Y-%m-%d %H:%M:%S WIB")
    except Exception:
        return str(ts)


def build_status(triggering_events, sources: dict[str, dict] | None = None) -> dict[str, dict]:
    """For each tracked source: did it finish since DAG 3's previous run?

    `triggering_events` is Airflow's `triggering_asset_events`: {asset: [asset events]}.
    """
    sources = sources or SOURCES
    status: dict[str, dict] = {}
    for key, src in sources.items():
        asset_ids = _ids(src["asset"])
        events = []
        for event_key, event_list in (triggering_events or {}).items():
            if _ids(event_key) & asset_ids:
                events.extend(event_list or [])

        stamped = [e for e in events if _field(e, "timestamp") is not None]
        latest = max(stamped, key=lambda e: _field(e, "timestamp")) if stamped else (events[-1] if events else None)

        warning = None
        if latest is not None:
            src_dag = _field(latest, "source_dag_id") or _field(_field(latest, "source_dag_run"), "dag_id")
            src_task = _field(latest, "source_task_id")
            if (src_dag and src_dag != src["dag_id"]) or (src_task and src_task != src["task_id"]):
                warning = (
                    f"event came from {src_dag}.{src_task}, but SOURCES expects "
                    f"{src['dag_id']}.{src['task_id']} - update SOURCES"
                )

        status[key] = {
            "label": src["label"],
            "dag_id": src["dag_id"],
            "task_id": src["task_id"],
            "pipeline": src["pipeline"],
            "ready": bool(events),
            "updates": len(events),
            "completed_at": _fmt_ts(_field(latest, "timestamp")) if latest is not None else None,
            "warning": warning,
        }
    return status


def format_status(status: dict[str, dict], run_when: str = RUN_WHEN) -> str:
    items = list(status.values())
    ready = [s for s in items if s["ready"]]
    waiting = [s for s in items if not s["ready"]]

    lines = [f"[DAG3] {len(ready)} of {len(items)} tracked sources ready (run rule: {run_when})"]
    for s in items:
        tag = "READY    " if s["ready"] else "NOT READY"
        line = f"  {tag}  {s['label']} | {s['dag_id']}.{s['task_id']} | pipeline: {s['pipeline']}"
        if s["ready"]:
            line += f" | finished {s['completed_at']}"
            if s["updates"] > 1:
                line += f" ({s['updates']} updates since DAG 3's last run)"
        else:
            line += " | no completion since DAG 3's last run"
        lines.append(line)
        if s["warning"]:
            lines.append(f"    ! {s['warning']}")

    def names(group):
        return ", ".join(f"{s['label']} ({s['pipeline']})" for s in group)

    if not ready:
        lines.append("[DAG3] No tracked source reported a completion (manual run?). Nothing is ready.")
    elif waiting:
        lines.append(f"[DAG3] Ready: {names(ready)}. Not ready yet: {names(waiting)}.")
    else:
        labels = " and ".join(s["label"] for s in items)
        pipelines = " and ".join(s["pipeline"] for s in items)
        lines.append(f"[DAG3] {labels} are both ready: pipelines {pipelines} have completed their run.")
    return "\n".join(lines)


def _schedule():
    assets = [src["asset"] for src in SOURCES.values()]
    if RUN_WHEN == "any":
        return reduce(operator.or_, assets)
    if RUN_WHEN == "all":
        return reduce(operator.and_, assets)
    raise ValueError(f"RUN_WHEN must be 'any' or 'all', got {RUN_WHEN!r}")


# ---- the DAG -------------------------------------------------------------------
@dag(
    dag_id="sigma_etl_dag_3",
    description="Runs when the tracked sigma_etl tasks finish and prints which pipelines are ready.",
    schedule=_schedule(),
    start_date=pendulum.datetime(2026, 11, 1, tz="Asia/Jakarta"),
    catchup=False,
    max_active_runs=1,
    default_args=default_args,
    tags=["sigma", "secondary", "assets"],
    doc_md=__doc__,
)
def sigma_etl_dag_3():
    @task
    def report_status(**context) -> dict:
        status = build_status(context.get("triggering_asset_events"))
        print(format_status(status))
        return {
            "ready": [s["label"] for s in status.values() if s["ready"]],
            "not_ready": [s["label"] for s in status.values() if not s["ready"]],
            "pipelines_ready": [s["pipeline"] for s in status.values() if s["ready"]],
        }

    report_status()


sigma_etl_dag_3()
#!/usr/bin/env python3
"""
Force-refresh every site that already has a processed Redivis release.

Reads the LEVANTE Entities Dataset table and refreshes each row whose
``Redivis processed dataset last update`` is set. ``update`` is copied onto
each per-site payload:

- omit / null: force-upload raw, run process_dataset, release processed
- ``raw``: force-upload raw and do not run process_dataset
- ``processed``: leave raw in place and only run process_dataset

The same entry point is the ``force_data_refresh`` Cloud Run operation
(Cloud Scheduler or POST to the HTTP trigger). This script is the local CLI.

``--runtime cloud`` (default) starts one Cloud Run Job per site and returns.
``--runtime local`` runs the same pipeline in this process, one site at a time.

No site is excluded. Rows with an empty processed-date column are skipped, as
are rows that have no Firestore siteId (the job would have nothing to query).

Examples:
  python force_data_refresh.py --dry-run
  python force_data_refresh.py
  python force_data_refresh.py --runtime local
  python force_data_refresh.py --update processed
  python force_data_refresh.py --update raw --dry-run
"""

from __future__ import annotations

import argparse
import json
import sys
import time

import settings
from shared import utils
from shared.airtable_services import AirtableServices
from shared.run_job_services import start_validation_job


def _date_is_empty(value) -> bool:
    if value is None:
        return True
    if isinstance(value, str) and not value.strip():
        return True
    return False


def _not_empty_formula() -> str:
    field = settings.config["AIRTABLE_FIELD_PROCESSED_DATASET_LAST_UPDATE"]
    return f"NOT({{{field}}}='')"


def list_refresh_sites() -> tuple[list[dict], list[dict]]:
    """
    Return ``(ready, skipped)`` Dataset rows.

    ``ready`` rows have a processed last-update date, a raw dataset name, and
    a real Firestore siteId. ``skipped`` rows matched the date filter but
    cannot be launched.
    """
    name_field = settings.config["AIRTABLE_FIELD_REDIVIS_DATASET_NAME"]
    raw_name_field = settings.config["AIRTABLE_FIELD_REDIVIS_NAME"]
    site_field = settings.config["AIRTABLE_FIELD_FIRESTORE_SITE_ID"]
    last_field = settings.config["AIRTABLE_FIELD_PROCESSED_DATASET_LAST_UPDATE"]
    raw_suffix = settings.config.get("RAW_DATASET_SUFFIX", "-raw")
    placeholder = settings.config.get("MISSING_SITE_ID_PLACEHOLDER", "missing_site_id")

    rows = AirtableServices().list_dataset_records(formula=_not_empty_formula())
    ready: list[dict] = []
    skipped: list[dict] = []
    for row in rows:
        fields = row.get("fields") or {}
        last_update = fields.get(last_field)
        if _date_is_empty(last_update):
            continue
        name = (fields.get(name_field) or "").strip()
        raw_name = (fields.get(raw_name_field) or "").strip() or (
            f"{name}{raw_suffix}" if name else ""
        )
        site_id = (fields.get(site_field) or "").strip()
        item = {
            "airtable_record_id": row.get("id"),
            "dataset_name": name,
            "dataset_id": raw_name,
            "site_id": site_id,
            "processed_last_update": last_update,
        }
        if not raw_name:
            item["reason"] = "missing Redivis name and Name"
            skipped.append(item)
            continue
        if not site_id or site_id == placeholder:
            item["reason"] = "missing Firestore siteId"
            skipped.append(item)
            continue
        ready.append(item)
    ready.sort(key=lambda item: item["dataset_id"])
    return ready, skipped


def parse_update(value) -> str | None:
    """Normalize the operation switch. null means the full raw-then-processed path."""
    if value is None:
        return None
    if not isinstance(value, str):
        raise ValueError('update must be null, "raw", or "processed"')
    text = value.strip().lower()
    if text in ("", "null", "none"):
        return None
    if text in ("raw", "processed"):
        return text
    raise ValueError('update must be null, "raw", or "processed"')


def build_refresh_payload(
    *, dataset_id: str, site_id: str, update: str | None = None
) -> dict:
    """One site payload. ``update`` is passed through; null keeps the full path."""
    update = parse_update(update)
    processed_only = update == "processed"
    payload = {
        "dataset_id": dataset_id,
        "is_save_to_storage": not processed_only,
        "is_force_uploading_to_redivis": not processed_only,
        "release_processed_dataset": True,
        "send_slack": True,
        "orgs": [
            {
                "org_id": dataset_id,
                "filters": {
                    "org_filter": {
                        "key": "districts",
                        "operator": "array_contains_any",
                        "value": [site_id],
                    }
                },
            }
        ],
    }
    if update:
        payload["update"] = update
    utils.DatasetParameters.model_validate(payload)
    return payload


def _run_local(payload: dict) -> int:
    """Same entry as ``python main.py`` for one dataset payload."""
    from main import _run_data_validation

    return _run_data_validation(dict(payload))


def _cloud_stagger_seconds(
    *, site_count: int, update: str | None, runtime: str, dry_run: bool
) -> float:
    """Spread cloud starts across the scheduler stagger window when process_dataset will run."""
    if dry_run or runtime != "cloud" or update == "raw" or site_count <= 1:
        return 0.0
    window_minutes = float(
        settings.config.get("CLOUD_SCHEDULER_STAGGER_WINDOW_MINUTES", 30)
    )
    if window_minutes <= 0:
        return 0.0
    return min(300.0, (window_minutes * 60.0) / site_count)


def run_force_data_refresh(
    *,
    update: str | None = None,
    dry_run: bool = False,
    runtime: str = "cloud",
    stagger_seconds: float | None = None,
) -> dict:
    """
    Refresh every Airtable site that already has a processed last-update date.

    ``runtime="cloud"`` starts one Cloud Run Job per site, staggered across
    ``CLOUD_SCHEDULER_STAGGER_WINDOW_MINUTES`` when ``update != "raw"`` so
    child jobs do not all contend for the 2-notebook ``process_dataset`` pool.
    ``runtime="local"`` runs the pipeline in this process.
    """
    utils.setup_project_environment()
    update = parse_update(update)
    if runtime not in ("cloud", "local"):
        raise ValueError('runtime must be "cloud" or "local"')

    ready, skipped = list_refresh_sites()
    delay_s = (
        _cloud_stagger_seconds(
            site_count=len(ready),
            update=update,
            runtime=runtime,
            dry_run=dry_run,
        )
        if stagger_seconds is None
        else max(0.0, float(stagger_seconds))
    )
    print(
        f"runtime={runtime} update={update or 'null'} stagger_s={delay_s:.1f} "
        f"sites with processed last update: "
        f"{len(ready)} ready, {len(skipped)} skipped"
    )
    for item in skipped:
        print(
            f"SKIP {item.get('dataset_id') or item.get('dataset_name') or item['airtable_record_id']}"
            f" — {item['reason']}"
        )

    started = []
    failed = []
    for item in ready:
        try:
            payload = build_refresh_payload(
                dataset_id=item["dataset_id"],
                site_id=item["site_id"],
                update=update,
            )
        except Exception as e:
            failed.append(
                {"dataset_id": item["dataset_id"], "error": f"{type(e).__name__}: {e}"}
            )
            print(f"ERROR {item['dataset_id']} {type(e).__name__}: {e}", file=sys.stderr)
            continue
        if dry_run:
            print(json.dumps({"runtime": runtime, "site": item, "payload": payload}, indent=2))
            continue
        if runtime == "local":
            print(f"RUNNING local {item['dataset_id']}", flush=True)
            try:
                code = _run_local(payload)
            except Exception as e:
                failed.append(
                    {"dataset_id": item["dataset_id"], "error": f"{type(e).__name__}: {e}"}
                )
                print(f"ERROR {item['dataset_id']} {type(e).__name__}: {e}", file=sys.stderr)
                continue
            if code != 0:
                failed.append(
                    {"dataset_id": item["dataset_id"], "error": f"local pipeline exited {code}"}
                )
                print(f"ERROR {item['dataset_id']} local pipeline exited {code}", file=sys.stderr)
                continue
            started.append({"dataset_id": item["dataset_id"], "execution": "local"})
            print(f"FINISHED local {item['dataset_id']}")
            continue
        if started and delay_s > 0:
            time.sleep(delay_s)
        try:
            result = start_validation_job(payload=payload)
        except Exception as e:
            failed.append({"dataset_id": item["dataset_id"], "error": f"{type(e).__name__}: {e}"})
            print(f"ERROR {item['dataset_id']} {type(e).__name__}: {e}", file=sys.stderr)
            continue
        execution = (result.get("execution_name") or "").rsplit("/", 1)[-1]
        started.append({
            "dataset_id": item["dataset_id"],
            "execution": execution or result.get("operation_name"),
        })
        print(f"STARTED {item['dataset_id']} {execution or result.get('operation_name')}")

    summary = {
        "update": update,
        "runtime": runtime,
        "dry_run": dry_run,
        "started": started,
        "failed": failed,
        "skipped": skipped,
    }
    print(json.dumps(summary, indent=2))
    return summary


def main() -> int:
    parser = argparse.ArgumentParser(
        description=(
            "Force-refresh every Airtable site with a processed dataset last update"
        )
    )
    parser.add_argument(
        "--runtime",
        choices=("cloud", "local"),
        default="cloud",
        help=(
            "cloud starts a Cloud Run Job per site (default). "
            "local runs the pipeline in this process, one site at a time."
        ),
    )
    parser.add_argument(
        "--update",
        choices=("raw", "processed"),
        default=None,
        help=(
            "Passed through to each site. Omit for a full raw upload plus "
            "processed release. raw skips process_dataset. processed leaves "
            "the current raw release in place."
        ),
    )
    parser.add_argument(
        "--dry-run",
        action="store_true",
        help="Print the sites and payloads without starting jobs",
    )
    args = parser.parse_args()
    summary = run_force_data_refresh(
        update=args.update,
        dry_run=args.dry_run,
        runtime=args.runtime,
    )
    if args.dry_run:
        return 0
    return 1 if summary["failed"] else 0


if __name__ == "__main__":
    sys.exit(main())

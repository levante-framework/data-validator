"""
Cloud Run Job entrypoint for data-validator.

Set ``DATA_VALIDATOR_PAYLOAD`` to a JSON object, or pass a ``.json`` file path as
the first CLI argument, or set ``DATA_VALIDATOR_PAYLOAD_FILE``, or pipe JSON on stdin.

- ``data_validation`` (default) — full Firestore → validate → GCS → Redivis pipeline
- ``open_assignments_sync`` — sync open assignments from Airtable
- ``weekly_report`` — weekly ops report to Slack
- ``daily_redivis_datasets_report`` — end-of-day raw/processed version summary to Slack
- ``redivis_individual_release`` — Airtable ↔ Redivis individual provisioning
- ``special_dataset_validation`` — Airtable special rows → raw + processed dataset
- ``force_data_refresh`` — refresh every site that already has a processed release
- ``migrate_scheduler_jobs`` — migrate daily cron jobs to the Cloud Run Job API

For ``data_validation``, the payload matches ``DatasetParameters`` (same as before,
without wrapping in ``operation``).
"""

from __future__ import annotations

import json
import logging
import os
import sys
import time
import uuid
from datetime import datetime, timezone

from pydantic import ValidationError

from shared import utils
from shared.payload_loader import load_payload_dict

logging.basicConfig(level=logging.INFO)


def _job_id() -> str:
    execution = (os.environ.get("CLOUD_RUN_EXECUTION") or "").strip()
    if execution:
        return execution.rsplit("/", 1)[-1]
    return f"local-{uuid.uuid4().hex[:8]}"


def _run_data_validation(data: dict) -> int:
    from validators.data_validation_pipeline import run_data_validation

    try:
        dataset_parameters = utils.DatasetParameters(**data)
    except ValidationError as e:
        logging.error("Payload validation failed: %s", e)
        return 1

    if not dataset_parameters.send_slack:
        dataset_parameters = dataset_parameters.model_copy(update={"send_slack": True})

    job_id = _job_id()
    # Per-site progress pings are noisy for daily crons; final Slack is gated on
    # a successful new Redivis release inside run_data_validation.
    slack_org_progress = False

    t0 = time.time()
    try:
        body, status = run_data_validation(
            dataset_parameters,
            start_time=t0,
            slack_org_progress=slack_org_progress,
            slack_summary_always=False,
        )
    except Exception as e:
        logging.exception(
            "data_validation crashed for dataset_id=%s job_id=%s",
            dataset_parameters.dataset_id,
            job_id,
        )
        try:
            from shared.slack_services import notify_slack

            notify_slack(
                f":rotating_light: *data-validator job failed* for "
                f"`{dataset_parameters.dataset_id}` (job `{job_id}`)\n"
                f"```{type(e).__name__}: {e}```"
            )
        except Exception as slack_err:
            logging.error("crash-alert Slack post failed: %s", slack_err)
        return 1

    if status != 200:
        logging.error("pipeline returned HTTP %s: %s", status, body)
        try:
            from shared.slack_services import notify_slack

            notify_slack(
                f":rotating_light: *data-validator job failed* for "
                f"`{dataset_parameters.dataset_id}` (job `{job_id}`)\n"
                f"Pipeline returned status {status}."
            )
        except Exception as slack_err:
            logging.error("failure Slack post failed: %s", slack_err)
        return 1

    logging.info("job completed successfully for %s", dataset_parameters.dataset_id)
    return 0


def _run_open_assignments_sync(data: dict) -> int:
    from sync.open_assignments import sync_open_assignments_from_airtable

    dry_run = bool(data.get("dry_run", False))
    try:
        result = sync_open_assignments_from_airtable(dry_run=dry_run)
    except ValueError as e:
        logging.error("open_assignments_sync failed: %s", e)
        return 1
    logging.info("open_assignments_sync result: %s", json.dumps(result, cls=utils.CustomJSONEncoder))
    return 0


def _run_weekly_report(data: dict) -> int:
    from validators.weekly_report import run_weekly_report

    dry_run = bool(data.get("dry_run", False))
    weeks = int(data.get("weeks") or 1)
    try:
        result = run_weekly_report(dry_run=dry_run, weeks=weeks)
    except Exception:
        logging.exception("weekly_report crashed")
        return 1
    logging.info("weekly_report result keys: %s", sorted(result.keys()))
    return 0


def _run_force_data_refresh(data: dict) -> int:
    from force_data_refresh import parse_update, run_force_data_refresh

    try:
        update = parse_update(data.get("update"))
    except ValueError as e:
        logging.error("force_data_refresh %s", e)
        return 1

    dry_run = data.get("dry_run", False)
    if isinstance(dry_run, str):
        dry_run = dry_run.strip().lower() in ("1", "true", "yes")
    else:
        dry_run = bool(dry_run)

    try:
        summary = run_force_data_refresh(
            update=update,
            dry_run=dry_run,
            runtime="cloud",
        )
    except Exception:
        logging.exception("force_data_refresh failed")
        return 1

    logging.info(
        "force_data_refresh update=%s dry_run=%s started=%s failed=%s skipped=%s",
        summary.get("update"),
        dry_run,
        len(summary.get("started") or []),
        len(summary.get("failed") or []),
        len(summary.get("skipped") or []),
    )
    if dry_run:
        return 0
    return 1 if summary.get("failed") else 0


def _run_daily_redivis_datasets_report(data: dict) -> int:
    from validators.daily_redivis_report import run_daily_redivis_datasets_report

    dry_run = bool(data.get("dry_run", False))
    try:
        result = run_daily_redivis_datasets_report(dry_run=dry_run)
    except Exception:
        logging.exception("daily_redivis_datasets_report crashed")
        return 1
    logging.info(
        "daily_redivis_datasets_report slack_posted=%s counts=%s",
        result.get("slack_posted"),
        result.get("counts"),
    )
    if not dry_run and not result.get("slack_posted"):
        logging.error(
            "daily_redivis_datasets_report did not post to Slack: %s",
            result.get("slack_error"),
        )
        return 1
    return 0


def _run_migrate_scheduler_jobs(data: dict) -> int:
    from shared.scheduler_services import SchedulerServices

    dry_run = bool(data.get("dry_run", False))
    if dry_run:
        logging.info("migrate_scheduler_jobs dry_run=true — listing jobs only")
        try:
            from google.cloud import scheduler_v1

            scheduler = SchedulerServices()
            legacy = []
            for job in scheduler._client.list_jobs(parent=scheduler.parent):
                if scheduler._needs_target_migration(job):
                    legacy.append(job.name.rsplit("/", 1)[-1])
            logging.info(
                "migrate_scheduler_jobs dry_run: %s job(s) would migrate: %s",
                len(legacy),
                legacy,
            )
        except Exception:
            logging.exception("migrate_scheduler_jobs dry_run failed")
            return 1
        return 0

    try:
        scheduler = SchedulerServices()
        summary = scheduler.migrate_all_legacy_scheduler_jobs()
    except Exception:
        logging.exception("migrate_scheduler_jobs failed")
        return 1

    if summary.get("errors"):
        logging.error("migrate_scheduler_jobs completed with errors: %s", summary)
        return 1
    logging.info("migrate_scheduler_jobs completed: %s", summary)
    return 0


def _run_redivis_individual_release(data: dict) -> int:
    from sync.redivis_release import check_redivis_individual_release_awaiting_slack

    dry_run = bool(data.get("dry_run", False))
    dataset_name_raw = data.get("dataset_name")
    dataset_name = (
        str(dataset_name_raw).strip() if dataset_name_raw is not None else None
    ) or None
    try:
        check_redivis_individual_release_awaiting_slack(
            dry_run=dry_run, dataset_name=dataset_name
        )
    except ValueError as e:
        logging.error("redivis_individual_release failed: %s", e)
        return 1
    return 0


def _run_special_dataset_validation(data: dict) -> int:
    from sync.special_dataset import run_special_dataset_validation

    dataset_name = str(data.get("dataset_name") or "").strip()
    test_mode_raw = data.get("test_mode", False)
    test_mode = (
        test_mode_raw.strip().lower() in ("1", "true", "yes")
        if isinstance(test_mode_raw, str)
        else bool(test_mode_raw)
    )
    test_dataset_name = str(data.get("test_dataset_name") or "").strip() or None
    result = run_special_dataset_validation(
        dataset_name,
        test_mode=test_mode,
        test_dataset_name=test_dataset_name,
    )
    logging.info(
        "special_dataset_validation result: %s",
        json.dumps(result, cls=utils.CustomJSONEncoder),
    )
    return 0 if result.get("success") else 1


def main() -> int:
    utils.setup_project_environment()

    try:
        payload = load_payload_dict()
    except RuntimeError as e:
        logging.error("%s", e)
        return 1

    operation = payload.pop("operation", "data_validation")
    logging.info(
        "data-validator job starting operation=%s at %s",
        operation,
        datetime.now(timezone.utc).isoformat(),
    )

    if operation == "data_validation":
        return _run_data_validation(payload)
    if operation == "open_assignments_sync":
        return _run_open_assignments_sync(payload)
    if operation == "weekly_report":
        return _run_weekly_report(payload)
    if operation == "daily_redivis_datasets_report":
        return _run_daily_redivis_datasets_report(payload)
    if operation == "redivis_individual_release":
        return _run_redivis_individual_release(payload)
    if operation == "special_dataset_validation":
        return _run_special_dataset_validation(payload)
    if operation == "force_data_refresh":
        return _run_force_data_refresh(payload)
    if operation == "migrate_scheduler_jobs":
        return _run_migrate_scheduler_jobs(payload)

    logging.error("Unknown operation: %r", operation)
    return 1


if __name__ == "__main__":
    sys.exit(main())

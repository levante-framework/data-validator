# data-validator

## Overview

`data-validator` runs as a **Cloud Run Job**. It pulls ROAR/LEVANTE data from
Firestore, validates it with Pydantic models, and writes the validated tables to
GCS. When configured, it also publishes a new Redivis dataset version.

High-level flow:
1. Fetch users/runs/trials/surveys and org metadata from Firestore.
2. Validate and normalize with Pydantic models.
3. Write JSON tables to a GCS bucket.
4. Optionally create/release a Redivis dataset version.

Daily per-site cron jobs are **Cloud Scheduler → Run Job API** triggers (not HTTP
to a Cloud Function).

## Architecture

Three ways to **start** a run; one place where **work** happens.

```mermaid
flowchart LR
  subgraph triggers["Triggers (start only)"]
    Postman["Postman / curl"]
    CLI["trigger_job.py"]
    Scheduler["Cloud Scheduler"]
  end

  subgraph gcp["GCP"]
    TriggerSvc["data-validator-trigger\n(Cloud Run Service)"]
    RunAPI["Run Job API"]
    Job["data-validator\n(Cloud Run Job)"]
  end

  subgraph worker["main.py"]
    Pipeline["Validate → GCS → Redivis\n+ Slack"]
  end

  Postman -->|"POST clean JSON + API-Key"| TriggerSvc
  CLI -->|"start_validation_job()"| RunAPI
  Scheduler -->|"OAuth POST :run"| RunAPI
  TriggerSvc --> RunAPI
  RunAPI --> Job
  Job --> Pipeline
```

| Component | File | Deployed as | Role |
|-----------|------|-------------|------|
| **Worker** | `main.py` | Cloud Run **Job** `data-validator` | Runs the pipeline (up to 24h, 32 GiB). Reads payload from env var, JSON file, or stdin. |
| **HTTP trigger** | `trigger_main.py` | Cloud Run **Service** `data-validator-trigger` | Accepts the same flat JSON + `API-Key` as the old Cloud Function; returns **202** and starts the job. |
| **CLI trigger** | `trigger_job.py` | Not deployed (run on your laptop) | Reads `payload.json`, calls the Run Job API via `shared/run_job_services.py`. |
| **Shared launcher** | `shared/run_job_services.py` | Library | Wraps clean JSON into the Run Job API request (`DATA_VALIDATOR_PAYLOAD` env injection). Used by HTTP trigger, CLI, and tests. |

**Why two trigger files?** They serve different callers, not duplicate logic:

- **`trigger_main.py`** — long-lived **HTTP server** (Flask/gunicorn) for Postman, curl, and the public trigger URL. Must stay up, validate `API-Key`, and speak HTTP.
- **`trigger_job.py`** — one-shot **CLI script** for developers who prefer `python trigger_job.py payload.json` or `--dry-run` without running a server or opening Postman.

Both call the same function: `start_validation_job()` in `shared/run_job_services.py`. Neither runs validation itself.

**Daily cron** bypasses both trigger files: Cloud Scheduler calls the Run Job API directly (OAuth), which is appropriate for automation and matches how GCP expects scheduled job runs.

## Features

- **Data extraction** from Firestore for users, runs, trials, surveys, and org entities.
- **Schema validation** with Pydantic plus project-specific rules.
- **GCS export** of validated tables and invalid rows.
- **Redivis publish** for new dataset versions when needed.
- **Slack notifications** on job start, per-org progress (multi-org runs), and final summary.

## Requirements

- Python 3.12+
- Docker (for local container runs)
- Access to LEVANTE Firebase / Redivis / GCP

Install dependencies locally:

```bash
pip install -r requirements.txt
```

## Job payload

Set environment variable `DATA_VALIDATOR_PAYLOAD` to a JSON object.

Full payload catalog (every operation and field): **[API.md](API.md)**.

Optional top-level `operation` (default `data_validation`):

| `operation` | Purpose |
|-------------|---------|
| `data_validation` | Full validate → GCS → Redivis pipeline |
| `open_assignments_sync` | Sync open assignments from Airtable |
| `weekly_report` | Weekly ops report to Slack |
| `daily_redivis_datasets_report` | End-of-day raw/processed version summary to Slack |
| `redivis_individual_release` | Per-site scheduler + Redivis provisioning |
| `special_dataset_validation` | Build a multi-site raw/processed dataset from Airtable Special Dataset rows |
| `force_data_refresh` | Refresh every site that already has a processed Redivis release |

### Data validation example

```json
{
  "dataset_id": "CO-bogota-rural-DE-CA",
  "is_save_to_storage": true,
  "is_force_uploading_to_redivis": true,
  "send_slack": true,
  "orgs": [
    {
      "org_id": "CO-bogota",
      "filters": {
        "org_filter": {
          "key": "districts",
          "operator": "array_contains_any",
          "value": ["kdCe535D1FGOtYp8YmYy"]
        },
        "date_filter": {
          "start_date": "2024-01-01",
          "end_date": "2025-12-31"
        }
      }
    }
  ]
}
```

Notes:
- Required fields: `dataset_id`, `is_save_to_storage`, `orgs` (non-empty list).
- `send_slack`: if `true`, posts Slack when the job starts, per-site progress (multi-org), and a final summary. Failures always post to Slack.
- GCS change detection compares both table row counts and the appended schema-row field/type shape. Adding, removing, or changing a field therefore publishes a new raw Redivis version even when no records were added or removed. `invalid_data` has no schema row and is compared by row count only. Removing an entire exported table also publishes a new raw version.
- `update`: omit or `null` keeps the full path (raw upload, then `process_dataset`). `"raw"` releases raw only and does not run the notebook. `"processed"` skips the Firestore pull, GCS write, and raw Redivis upload, then runs `process_dataset` on the existing `*-raw` dataset and releases processed (unless `release_processed_dataset` is `false`). `dataset_id` must end with `-raw` for `"processed"`. Existing cron jobs omit this field and need no change.
- Raw exports whose tables are only the appended `schema_row` (every table has one row) also skip `process_dataset` and do not release a processed companion. That covers empty sites such as `rfp1-donders-intl-ys-raw` / `rfp1-calgary-intl-ys-raw`. Sites with real rows (for example `rfp1-utdt-intl-ys-raw`) still process. Cron payloads need no change. Those template/schema-only sites do **not** post a daily Slack summary (GCS or notebook failures still Slack). The weekly report lists them in a separate schema-only section instead of active/quiet/missing.
- `release_processed_dataset`: if `true` (default), after a successful notebook run the validator **releases** the unmarked processed dataset. Omit/`null`/`true` keep that default (no cron changes). Set `false` to leave processed `next` unreleased and skip the Airtable processed-date stamp.
- After a new raw release, the job idle-claims a `process_dataset` notebook from `REDIVIS_PROCESS_WORKFLOW_POOL` (`process_dataset:zr0v` and `process_dataset_copy1:y0tn`). A Firestore lease on the admin DB (`locks/process_dataset_*`) is taken before re-pointing that copy, held until our notebook job finishes, and heartbeated so a crash expires. If every copy is busy or leased, the job waits up to `REDIVIS_PROCESS_BUSY_RETRY_MAX_SECONDS` (default 6 hours). On `Notebook is already running` or a held lease, it tries the other copy immediately. Cron payloads are unchanged.
- After `process_dataset` starts, completion is bound to a **new** `currentJob.id` (not `lastRunJob`, which can be the previous site) — not to the live workflow datasource pointer, since another site may re-point the shared source after our job finishes.
- When the notebook finishes successfully, the validator **releases** the unmarked processed dataset (the notebook writes an unreleased `next` version; release is not done inside the workflow). Airtable **Redivis processed dataset last update** is written only when that `release()` actually publishes a new processed version. If the notebook or that release fails, the Cloud Run Job **exits 1** so Scheduler retries.
- Quiet GCS day / retry (no new raw): see the decision tree below. Leftover processed `next` is `release()`d if the last Firestore log has `process_dataset.ran=true` and `next` is timestamp-fresh vs current raw **or** Redivis omits those version timestamps (so freshness cannot be computed). A fresh-looking `next` after a failed notebook is treated as incomplete and the notebook is re-run. A `next` known to be older than current raw is also re-run, not published.

```mermaid
flowchart TD
  start[Job starts] --> upd{update?}
  upd -->|processed| nbExisting[Run process_dataset on existing raw]
  nbExisting --> nbrok
  upd -->|null or raw| flags{save to storage?}
  flags -->|no| stats[Validate only]
  flags -->|yes| gcs[Validate, write GCS]
  gcs --> newraw{New raw Redivis version?}
  newraw -->|yes| nb[Idle-claim notebook, run process_dataset]
  newraw -->|no| quiet[Quiet day / Scheduler retry]
  nb --> nbrok{Notebook ran=true?}
  nbrok -->|no| exit1[Exit 1]
  nbrok -->|yes| relflag{release_processed_dataset?}
  relflag -->|false| doneSkip[Leave next unreleased]
  relflag -->|true| rel[release processed next]
  rel --> relok{Released?}
  relok -->|yes| air[Stamp Airtable]
  relok -->|no| exit1
  quiet --> skipp{update raw or schema-only raw?}
  skipp -->|yes| skip[Do nothing]
  skipp -->|no| nextq{Processed has next?}
  nextq -->|yes| stale{Can compare next vs raw timestamps?}
  stale -->|no timestamps| logq{Last log notebook ran=true?}
  stale -->|next older than raw| rerun[Re-run process_dataset]
  stale -->|next as new as raw| logq
  logq -->|yes and release flag| rel
  logq -->|no / unknown| rerun
  nextq -->|no| lag{Released processed older than current raw?}
  lag -->|yes| rerun
  lag -->|no| skip
  rerun --> nbrok
```
- Task timeout: **24 hours** (`86400s`).
- If `is_save_to_storage` is `false` and `update` is omitted, the job validates and returns stats only.

### Auxiliary operations

```json
{"operation": "weekly_report", "dry_run": false, "weeks": 1}
```

```json
{"operation": "daily_redivis_datasets_report", "dry_run": false}
```

Posts one message to `#daily-redivis-datasets-report` (secret
`slackDailyRedivisDatasetsReportWebHook`). Lists failed sites and sites whose
raw or processed version changed today. Processed `before → after` comes from
that day's Firestore log. Unchanged sites are a count. Scheduled at 1:30pm PT,
after the noon per-site jobs. A newer execution that is still running is
listed as still running, including when an earlier log exists.



`weeks` widens the window to the last N complete Mon–Sun PST weeks (default 1).
Only `weeks=1` stores the schema-drift snapshot. Totals use `old → new (+Δ)`
for users (by role), runs, trials, assignments, users with surveys, archived,
and disabled. Users, runs, and trials show `new valid / new total (pct%)`
for rows added in the window. The increase-in-users-with-surveys line is role
compares only. Per-site runs
and trials show that fraction without the `new valid` label. Assignments follow
trials. Invalid counts are omitted. Per-site activity is two lines: users,
roles, runs, and trials, then survey people (`sv`), assignments
(`before → now (+opened)`), archived, disabled. A decrease counts as activity,
so a disabled-user drop is listed per site.
Empty/schema-only raws get their own section.

```json
{"operation": "redivis_individual_release", "dry_run": false, "dataset_name": "optional-single-site"}
```

```json
{"operation": "special_dataset_validation", "dataset_name": "levante-data-pilots-raw"}
```

This operation reads matching rows from Airtable table `tbllc141VVhJfsKNa`,
builds one validator organization scope per row, forces a new raw Redivis release,
runs `process_dataset`, verifies that the unmarked processed dataset received a
new released version, backfills empty `processed_ref_id` cells, and posts one
Slack summary.

Test mode uses the same live Airtable query scopes but redirects all Redivis/GCS
output to an explicit test raw dataset. It skips Airtable `processed_ref_id`
verification/writeback and still sends Slack:

```json
{
  "operation": "special_dataset_validation",
  "dataset_name": "levante-data-pilots-raw",
  "test_mode": true,
  "test_dataset_name": "TEST-ethan-special-dataset-raw"
}
```

```json
{"operation": "open_assignments_sync", "dry_run": false}
```

```json
{"operation": "force_data_refresh", "update": null, "dry_run": false}
```

`update` is copied onto each per-site job. Omit or `null` force-uploads raw and
releases processed. `"raw"` stops after the raw release. `"processed"` leaves
raw in place and only runs the notebook. `dry_run: true` lists the sites
without starting jobs. The same switch is `python force_data_refresh.py --update processed`.

## Local development

### Python (no Docker)

```bash
export project_id=hs-levante-data-validator
export LOCAL_ADMIN_SERVICE_ACCOUNT=/path/to/admin_sa.json

export DATA_VALIDATOR_PAYLOAD='{"dataset_id":"...", "is_save_to_storage":false, "orgs":[...]}'
python main.py
```

### Docker (matches Cloud Run Job)

Build:

```bash
docker build -t data-validator .
```

Run validation (mount your service account):

```bash
docker run --rm \
  -e project_id=hs-levante-data-validator \
  -e LOCAL_ADMIN_SERVICE_ACCOUNT=/secrets/admin.json \
  -e DATA_VALIDATOR_PAYLOAD='{"dataset_id":"MY-SITE","is_save_to_storage":false,"send_slack":false,"orgs":[{"org_id":"MY-SITE","filters":{"date_filter":{"start_date":"2024-01-01","end_date":"2025-12-31"}}}]}' \
  -v /path/to/admin_sa.json:/secrets/admin.json:ro \
  data-validator
```

Exit code `0` = success; non-zero = failure (Slack crash alert on failure when `send_slack` is true).

## Triggering in GCP

Use the **HTTP trigger service** for the same clean JSON body as before (Postman,
curl, etc.). It validates `API-Key`, starts the Cloud Run Job, and returns **202**.

```
POST https://data-validator-trigger-<hash>-uc.a.run.app/
```

(Find the exact URL: `gcloud run services describe data-validator-trigger --region us-central1 --format='value(status.url)'`)

### Headers

```
Content-Type: application/json
API-Key: <validator api key>
```

### Request body (unchanged from the Cloud Function era)

```json
{
  "dataset_id": "pilot-uniandes-co-bogota",
  "is_save_to_storage": false,
  "send_slack": true,
  "orgs": [
    {
      "org_id": "pilot-uniandes-co-bogota",
      "filters": {
        "org_filter": {
          "key": "districts",
          "operator": "array_contains_any",
          "value": ["YOUR_SITE_ID"]
        },
        "date_filter": {
          "start_date": "2024-01-01",
          "end_date": "2025-12-31"
        }
      }
    }
  ]
}
```

Optional `"operation"` for auxiliary jobs: `weekly_report`,
`daily_redivis_datasets_report`, `open_assignments_sync`,
`redivis_individual_release`, `force_data_refresh`, `migrate_scheduler_jobs`.

### Postman / curl example

```bash
curl -X POST "$TRIGGER_URL" \
  -H "Content-Type: application/json" \
  -H "API-Key: $VALIDATOR_API_KEY" \
  -d @payload.json
```

The heavy work runs in the **Cloud Run Job** (`data-validator`); the HTTP service
only launches it and returns immediately with execution metadata.

### Manual run (gcloud or JSON file)

**CLI helper** (recommended — pass a pretty-printed JSON file):

```bash
python trigger_job.py payload.json
```

**Force refresh** every Dataset row whose `Redivis processed dataset last update` is set. Each job force-uploads raw, runs the notebook, releases the processed dataset, and posts Slack. `--update processed` leaves raw in place. The same body can be POSTed to the HTTP trigger or set as a Scheduler payload:

```json
{"operation": "force_data_refresh", "update": "processed"}
```

```bash
python force_data_refresh.py --dry-run
python force_data_refresh.py                  # Cloud Run Job per site
python force_data_refresh.py --runtime local  # this machine, one site at a time
python force_data_refresh.py --update processed
python force_data_refresh.py --update raw --dry-run
```

**gcloud** with a JSON file:

```bash
export DATA_VALIDATOR_PAYLOAD_FILE=payload.json
PAYLOAD=$(python3 -c "import json; print(json.dumps(json.load(open('$DATA_VALIDATOR_PAYLOAD_FILE')), separators=(',', ':')))")
gcloud run jobs execute data-validator \
  --region us-central1 \
  --update-env-vars "DATA_VALIDATOR_PAYLOAD=${PAYLOAD}"
```

**Local job run** (same pretty JSON file, no GCP):

```bash
export project_id=hs-levante-data-validator
export LOCAL_ADMIN_SERVICE_ACCOUNT=/path/to/admin_sa.json
python main.py payload.json
```

Or: `export DATA_VALIDATOR_PAYLOAD_FILE=payload.json && python main.py`

Monitor execution:

```bash
gcloud run jobs executions list --job data-validator --region us-central1
gcloud logging read 'resource.type="cloud_run_job" AND resource.labels.job_name="data-validator"' --limit 50
```

### Local HTTP trigger (Postman against localhost)

```bash
export project_id=hs-levante-data-validator
export LOCAL_ADMIN_SERVICE_ACCOUNT=/path/to/admin_sa.json
flask --app trigger_main run --port 8080
```

Then POST the same JSON body to `http://127.0.0.1:8080/` with the `API-Key` header.

### Migrate existing Cloud Scheduler jobs

After deploy, run once to retarget legacy Cloud Function cron jobs:

```bash
gcloud run jobs execute data-validator \
  --region us-central1 \
  --update-env-vars DATA_VALIDATOR_PAYLOAD='{"operation":"migrate_scheduler_jobs"}'
```

### Daily per-site cron (Cloud Scheduler)

`redivis_individual_release` creates or **migrates** Cloud Scheduler jobs to POST
to the **Run Job API**:

`https://run.googleapis.com/v2/projects/{project}/locations/us-central1/jobs/data-validator:run`

with OAuth (scheduler service account). Re-run `redivis_individual_release` after
deploy to migrate existing jobs off the old Cloud Function URL.

The scheduler OAuth service account needs permission to run the job
(`roles/run.developer` or `run.jobs.run`). Default: `{project_id}@appspot.gserviceaccount.com`
(override via `CLOUD_SCHEDULER_OAUTH_SERVICE_ACCOUNT` in `settings.py`).

## Deployment

GitHub Actions (`.github/workflows/deploy_to_gcf.yml`) deploys on push to `main` or
`dev`:

- **Cloud Run Job** `data-validator` — runs validation (32 GiB, 24h)
- **Cloud Run Service** `data-validator-trigger` — HTTP API with clean JSON (512 MiB)

The deploy service account needs:

- `roles/run.admin`, `roles/iam.serviceAccountUser`, `roles/storage.admin`
- `roles/cloudbuild.builds.editor`, `roles/artifactregistry.writer` (for `--source` deploy)

Manual deploy:

```bash
gcloud run jobs deploy data-validator \
  --source . \
  --region us-central1 \
  --memory 32Gi \
  --cpu 8 \
  --task-timeout 86400s \
  --max-retries 0 \
  --command python \
  --args main.py

gcloud run deploy data-validator-trigger \
  --source . \
  --region us-central1 \
  --memory 512Mi \
  --timeout 60s \
  --allow-unauthenticated \
  --command gunicorn \
  --args trigger_main:app,--bind,:8080,--workers,1,--threads,2
```

## Slack

Unchanged behavior for validation jobs:

- Job started message when `send_slack: true`
- Per-org progress for multi-org runs
- Final summary on success
- Crash / failure alerts always posted for validation failures

Auxiliary operations (`weekly_report`, `daily_redivis_datasets_report`,
`redivis_individual_release`) use their existing Slack formatters. The daily
Redivis summary posts only to `slackDailyRedivisDatasetsReportWebHook`.

## Acknowledgments

- ROAR and LEVANTE team

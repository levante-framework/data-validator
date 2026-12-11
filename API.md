# API payloads

HTTP trigger (`POST` to `data-validator-trigger` with `API-Key`) and Cloud Run Job
(`DATA_VALIDATOR_PAYLOAD`) use the same JSON body.

Omit `operation` to run **data validation**. Extra fields are rejected
(`extra=forbid` on data-validation payloads).

Boolean fields accept `true` / `false`, or strings `"true"` / `"1"` / `"yes"`
and `"false"` / `"0"` / `"no"`.

---

## `data_validation` (default)

Daily cron jobs use this shape. They omit `operation`, `update`,
and `release_processed_dataset`.

```json
{
  "operation": "data_validation",
  "dataset_id": "pilot-uniandes-co-bogota-raw",
  "is_save_to_storage": true,
  "is_force_uploading_to_redivis": false,
  "update": null,
  "release_processed_dataset": true,
  "send_slack": true,
  "orgs": [
    {
      "org_id": "pilot-uniandes-co-bogota-raw",
      "is_user_id_masked": false,
      "user_number_limit": null,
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

### Top-level fields

| Field | Required | Default | Meaning |
|-------|----------|---------|---------|
| `operation` | no | `data_validation` | Job type. |
| `dataset_id` | **yes** | — | Redivis / GCS dataset name (site crons use `{Name}-raw`). |
| `is_save_to_storage` | **yes** | — | `false`: validate only (no GCS / Redivis), unless `update` is `"processed"`. `true`: write tables. |
| `is_force_uploading_to_redivis` | no | `false` | `true`: force a new raw Redivis version even if GCS is unchanged. |
| `update` | no | `null` | `null` / omit: pull and upload raw, then run `process_dataset` unless the raw export is schema-only (every table is the single appended `schema_row`). Schema-only raw also skips processed `release()` and does **not** post a Slack summary (GCS / notebook failures still Slack). `"raw"`: after a new raw release, do **not** run `process_dataset`. `"processed"`: do **not** query Firestore, write GCS, or upload a raw Redivis version. Run `process_dataset` on the existing `*-raw` dataset, then release processed unless `release_processed_dataset` is `false`. `dataset_id` must end with `-raw`. `orgs` is still required by the payload schema and is ignored. **Cron jobs need no change.** |
| `release_processed_dataset` | no | `true` | After a successful notebook run, release the unmarked processed dataset (`next`). Omit / `null` / `true`: release (default). `false`: leave `next` unreleased and skip the Airtable processed-date stamp. **Cron jobs need no change.** If release (or the notebook) fails, the job **exits non-zero** so Cloud Scheduler retries. A retry with unchanged GCS `release()`s leftover `next` when the last Firestore log shows `process_dataset.ran=true` and either `next` is at least as new as current raw **or** Redivis omits those version timestamps. A leftover `next` after a **failed** or missing notebook log is treated as incomplete and the notebook is **re-run**. An older leftover `next` (timestamp-stale vs current raw) is also re-run, not published. If there is no `next` but processed is older than current raw, the retry also re-runs `process_dataset`. Airtable is stamped only when `release()` actually published a new processed version. |
| `send_slack` | no | `false` | `true`: Slack on start; final summary when a new Redivis version is released, on processed catch-up, or when `update` is `"processed"`. Failures always Slack. |
| `orgs` | **yes** | — | Non-empty list of organization scopes (see below). |

### `orgs[]` fields

| Field | Required | Default | Meaning |
|-------|----------|---------|---------|
| `org_id` | **yes** | — | Label for this scope (usually the dataset / site id). |
| `is_user_id_masked` | no | `false` | Pseudonymize user ids in the export. |
| `user_number_limit` | no | `null` | Cap sampled users (≥ 1). Split 40% students / 40% parents / 20% teachers. |
| `filters` | **yes** | — | At least one of `org_filter`, `date_filter`. |

### `filters.org_filter`

| Field | Allowed values |
|-------|----------------|
| `key` | `groups` \| `administrations` \| `districts` \| `schools` \| `classes` |
| `operator` | `array_contains_any` only |
| `value` | Non-empty list of strings (max 30) |

### `filters.date_filter`

| Field | Format |
|-------|--------|
| `start_date` | `YYYY-MM-DD` |
| `end_date` | `YYYY-MM-DD` (≥ `start_date`) |

If omitted, Firestore export uses a wide window (`2024-01-01` … `2050-01-01`).

### Minimal cron-style body (defaults apply)

```json
{
  "dataset_id": "rfp1-sheffield-gb-main-raw",
  "is_save_to_storage": true,
  "send_slack": true,
  "orgs": [
    {
      "org_id": "rfp1-sheffield-gb-main-raw",
      "filters": {
        "org_filter": {
          "key": "districts",
          "operator": "array_contains_any",
          "value": ["UgLeW6VgHJx1UFVXdrvF"]
        }
      }
    }
  ]
}
```

Runs processing after a new raw release and **releases the processed dataset**.

### Raw only (no notebook)

```json
{
  "dataset_id": "rfp1-sheffield-gb-main-raw",
  "is_save_to_storage": true,
  "update": "raw",
  "send_slack": true,
  "orgs": [ { "org_id": "rfp1-sheffield-gb-main-raw", "filters": { "org_filter": { "key": "districts", "operator": "array_contains_any", "value": ["UgLeW6VgHJx1UFVXdrvF"] } } } ]
}
```

### Processed only (existing raw, no Firestore pull)

```json
{
  "dataset_id": "rfp1-sheffield-gb-main-raw",
  "is_save_to_storage": false,
  "update": "processed",
  "release_processed_dataset": true,
  "send_slack": true,
  "orgs": [ { "org_id": "rfp1-sheffield-gb-main-raw", "filters": { "org_filter": { "key": "districts", "operator": "array_contains_any", "value": ["UgLeW6VgHJx1UFVXdrvF"] } } } ]
}
```

`orgs` is ignored. The notebook reads the current raw release and publishes the processed dataset.

### Notebook but do not release processed `next`

```json
{
  "dataset_id": "rfp1-sheffield-gb-main-raw",
  "is_save_to_storage": true,
  "release_processed_dataset": false,
  "send_slack": true,
  "orgs": [ { "org_id": "rfp1-sheffield-gb-main-raw", "filters": { "org_filter": { "key": "districts", "operator": "array_contains_any", "value": ["UgLeW6VgHJx1UFVXdrvF"] } } } ]
}
```

### Validate only (no GCS / Redivis)

```json
{
  "dataset_id": "rfp1-sheffield-gb-main-raw",
  "is_save_to_storage": false,
  "send_slack": false,
  "orgs": [ { "org_id": "rfp1-sheffield-gb-main-raw", "filters": { "org_filter": { "key": "districts", "operator": "array_contains_any", "value": ["UgLeW6VgHJx1UFVXdrvF"] } } } ]
}
```

---

## `force_data_refresh`

Reads the Airtable Dataset table and starts one Cloud Run Job per site whose
`Redivis processed dataset last update` is set. `update` is copied onto each
per-site `data_validation` payload (`null` / `"raw"` / `"processed"`).

```json
{
  "operation": "force_data_refresh",
  "update": null,
  "dry_run": false
}
```

Processed only (existing raw, no Firestore pull):

```json
{
  "operation": "force_data_refresh",
  "update": "processed"
}
```

| Field | Required | Default | Meaning |
|-------|----------|---------|---------|
| `operation` | **yes** | — | Must be `force_data_refresh`. |
| `update` | no | `null` | Passed through to every site. `null` / omit: force-upload raw, run `process_dataset`, release processed. `"raw"`: force-upload raw and skip `process_dataset`. `"processed"`: leave the current raw release in place and only run `process_dataset`. |
| `dry_run` | no | `false` | `true`: list the sites and payloads without starting jobs. |

Rows with an empty processed-date column, or with no Firestore site id, are skipped.
Cloud starts are staggered across `CLOUD_SCHEDULER_STAGGER_WINDOW_MINUTES` (30 min, capped at 5 min between sites) when `update` is `null` or `"processed"` so child jobs do not all contend for the 2-notebook `process_dataset` pool.
A failed site start makes the parent job exit non-zero. A retry launches the full set again.

---

## `weekly_report`

```json
{
  "operation": "weekly_report",
  "dry_run": false,
  "weeks": 1
}
```

| Field | Required | Default | Meaning |
|-------|----------|---------|---------|
| `operation` | **yes** | — | Must be `weekly_report`. |
| `dry_run` | no | `false` | `true`: assemble the report without posting Slack. |
| `weeks` | no | `1` | Number of complete calendar weeks (Mon–Sun PST) ending last Sunday. `2` covers the last two weeks in one report. Only `weeks=1` stores the schema-drift snapshot, so ad-hoc multi-week runs cannot overwrite the weekly baseline. **Cron jobs need no change.** |

Report content: week-over-week totals as `old → new (+Δ)` for users (split into
children / teachers / caregivers), runs, trials, users with one or more surveys,
archived, and disabled. Users, runs, and trials show `new valid / new total (pct%)`
for rows added in the window. The increase-in-users-with-surveys line is role
compares only. Per-site runs and trials show the same fraction without the
`new valid` label. Users and survey people on a site are `old → new (+Δ)` only. Invalid
row counts are omitted. Assignments sit on the totals line after trials as
`before → now (+opened this week)` from live Firestore `administrations`
(`dateOpened` or `createdAt` in the window); names of ones opened this week are
listed on that line.
Activity comes from validator Firestore logs, not Redivis row counts. The survey
role counts are people, not `surveys` / `survey_responses` table rows.
Per-site entries are two lines: (1) users, then children / teachers / caregivers,
then runs and trials with `new valid / new total` and no `new valid` label;
(2) `sv` survey people by role, `assignments` (`before → now (+opened)`), archived, and
disabled — all as `old → new (+Δ)`. A site stays in that list when any of those
counts moves up or down (including a user drop from the disabled filter, and
archived/disabled themselves). Quiet means the validator ran and every compared
count is unchanged. Empty/schema-only raws (every table is the single
`schema_row`) are listed in a separate section and omitted from
active/quiet/missing.

---

## `daily_redivis_datasets_report`

End-of-day raw / processed version summary for `#daily-redivis-datasets-report`.
Cloud Scheduler runs this at **1:30pm PT**, after the per-site jobs that start
between 12:00 and 12:29 PT.

```json
{
  "operation": "daily_redivis_datasets_report",
  "dry_run": false
}
```

| Field | Required | Default | Meaning |
|-------|----------|---------|---------|
| `operation` | **yes** | — | Must be `daily_redivis_datasets_report`. |
| `dry_run` | no | `false` | `true`: build the message and do not post Slack. |

The message lists sites whose run failed and sites whose raw or processed
version changed today. Processed `before → after` comes from that day's
Firestore log. Raw is `released` or `unchanged` from the same log. A failure
is listed even when raw was also released. A newer execution that is still
running, or that failed before writing a log, overrides an earlier log.
Unchanged sites are a count. A per-site execution still going at report time
is listed under still running. Sites with no log and no execution today are
listed under no run. Posts only to Secret Manager secret
`slackDailyRedivisDatasetsReportWebHook` (no fallback to `validator-info`).
The job exits non-zero if that post fails.

---

## `open_assignments_sync`

```json
{
  "operation": "open_assignments_sync",
  "dry_run": false
}
```

| Field | Required | Default | Meaning |
|-------|----------|---------|---------|
| `operation` | **yes** | — | Must be `open_assignments_sync`. |
| `dry_run` | no | `false` | `true`: read Airtable / Firestore only; no Airtable writes. Slack still lists sites. |

---

## `redivis_individual_release`

```json
{
  "operation": "redivis_individual_release",
  "dry_run": false,
  "dataset_name": "pilot-uniandes-co-bogota"
}
```

| Field | Required | Default | Meaning |
|-------|----------|---------|---------|
| `operation` | **yes** | — | Must be `redivis_individual_release`. |
| `dry_run` | no | `false` | `true`: no Airtable / Scheduler / Redivis writes. |
| `dataset_name` | no | all sites | Limit to one Airtable dataset `Name` (processed / unmarked). Omit to process the full table. |

---

## `special_dataset_validation`

Live (writes the named raw + processed datasets):

```json
{
  "operation": "special_dataset_validation",
  "dataset_name": "levante-data-pilots-raw"
}
```

Test mode (same Airtable scopes, output redirected):

```json
{
  "operation": "special_dataset_validation",
  "dataset_name": "levante-data-pilots-raw",
  "test_mode": true,
  "test_dataset_name": "TEST-ethan-special-dataset-raw"
}
```

| Field | Required | Default | Meaning |
|-------|----------|---------|---------|
| `operation` | **yes** | — | Must be `special_dataset_validation`. |
| `dataset_name` | **yes** | — | Airtable special-dataset raw name; must end with `-raw`. |
| `test_mode` | no | `false` | `true`: write to `test_dataset_name` instead; skip Airtable `processed_ref_id` writeback. |
| `test_dataset_name` | if `test_mode` | — | Must start with `TEST-` and end with `-raw`. |

Uses default `release_processed_dataset=true` on the inner validation run.

---

## `migrate_scheduler_jobs`

One-time helper to retarget Cloud Scheduler jobs at the Run Job API.

```json
{
  "operation": "migrate_scheduler_jobs",
  "dry_run": true
}
```

| Field | Required | Default | Meaning |
|-------|----------|---------|---------|
| `operation` | **yes** | — | Must be `migrate_scheduler_jobs`. |
| `dry_run` | no | `false` | `true`: list jobs that would migrate; no updates. |

---

## How to send

**HTTP trigger** (returns 202; job runs in Cloud Run):

```
POST https://data-validator-trigger-<hash>-uc.a.run.app/
Content-Type: application/json
API-Key: <validator API key>
```

**Local job process:**

```bash
export project_id=hs-levante-data-validator
export LOCAL_ADMIN_SERVICE_ACCOUNT=/path/to/admin_sa.json
python main.py payload.json
```

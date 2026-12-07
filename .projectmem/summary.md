# projectmem - daily-qc-dashboard

_Last updated: 2026-12-07_

## Project purpose
Replace this placeholder with a concise description of what this project does, who it serves, and the main technologies or runtime assumptions.

## Recent issues
- [DONE] #legacy_4afa Legacy issue: fix(airflow): resolve execution api jwt token and docker bind mount busy error (fixed)
- [DONE] #legacy_289e Legacy issue: fix: update lazada canceled order filter to use OR condition (fixed)

## Decisions
- No decisions logged yet.

## Notes
- Append .idea file into ignore
- Remove .idea from git tracking
- Merge remote-tracking branch 'origin/main' into nhat
- Remove .idea from git tracking after merge
- feat: add visitor_seller for accuracy check and visitor_sku for monitor data coming
- Merge main branch
- chore(config): untrack airflow logs, update docker-compose and environment configs
- feat(airflow): group client fetch tasks with TaskGroup and add multi-cron timetable
- feat(pipeline): localize dashboard, ETL pipeline, and reconciliation to English for production
- test(pipeline): add comprehensive tests for DAG structure, multi-session DB, timetable, and API trigger

## Key files
- `fetch_data.py`
- `README.md`
- `app.py`
- `clients.example.json`
- `requirements.txt`
- `queries/visitor_sku.sql`
- `.idea/inspectionProfiles/Project_Default.xml`
- `.idea/daily_qc_dashboard.iml`
- `.idea/misc.xml`
- `.idea/inspectionProfiles/profiles_settings.xml`
- `.idea/.gitignore`
- `reconcile_csv.py`
- `.idea/modules.xml`
- `.idea/vcs.xml`
- `queries/visitor_seller.sql`
- `queries/raw.sql`
- `queries/api.sql`
- `airflow/logs/dag_id=dag_qc_data_fetch/run_id=manual__2026-11-04T10\357\200\27259\357\200\27210.286421+00\357\200\27200/task_id=fetch_client_mars_wrigley/attempt=2.log`
- `airflow/logs/dag_id=dag_qc_data_fetch/run_id=scheduled__2026-11-04T10\357\200\27245\357\200\27200+00\357\200\27200/task_id=fetch_client_inova_pharma/attempt=6.log`
- `airflow/logs/dag_id=dag_qc_data_fetch/run_id=scheduled__2026-11-04T10\357\200\27245\357\200\27200+00\357\200\27200/task_id=fetch_client_loreal_group_ph/attempt=2.log`

## Open questions
- None logged yet.

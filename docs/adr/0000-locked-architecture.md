# ADR 0000: Locked Architecture Decisions (TITAN MOMENTUM SOP V3.0 Rev 1)

- **Codebase:** Private GitHub repo (`amitabhkumar/TITAN_MOMENTUM`). Source control and immutable release tags only — no GitHub Actions cron or workflow pipelines.
- **Storage:** Google Drive (`amitabh.kumar2699@gmail.com`), dedicated root folder `TITAN_MOMENTUM_STRATEGY` (`1Oi3-cbl6jQZn_9r5h0OgN7IKI-DytOEi`), authenticated via OAuth 2.0 credentials stored in GCP Secret Manager.
- **Execution Platform:** Google Cloud Project `titan-momentum-strategy`, region `asia-south1`, timezone `Asia/Kolkata`.
- **Build & Orchestration:** Google Cloud Build -> Artifact Registry (`titan-momentum`) -> Cloud Run Jobs (`--tasks=1 --parallelism=1 --max-retries=0`) -> Cloud Scheduler (`Asia/Kolkata`).
- **Concurrency & Drive Ledger Safety:** 4 sequential Cloud Run Jobs (each executes `ingest-*` immediately followed by its paired `pipeline-*` in one execution) targeting the 4 SOP V3.0 clocks (`08:30`, `16:30`, `22:00`, Sat `08:00` IST) to eliminate cross-job JSONL overwrite races on Google Drive.
- **Excluded:** No Windows Task Scheduler, no GitHub Actions cron, no local Docker requirement.

## Storage Rule (SOP §1, §5, Ref A)
- All raw source data (`staging/`), ledgers (`ledger/`), frozen JSON (`frozen/`), and PDFs (`pdf/`) are stored on Google Drive.
- Discarding raw exchange files on container exit is a SOP V3 violation, not a storage optimization.
- **Retention policy:** 30-day rolling retention for `staging/`, indefinite retention for `ledger/`, `frozen/`, and `pdf/`.

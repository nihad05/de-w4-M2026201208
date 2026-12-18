# de-w4-M2026201208 — Etibarsız API-dən idempotent pipeline

Python ilə Data Mühəndisliyi · Həftə 4 · Tələbə ID: **M2026201208** · Qrup: M656a

Fərdi API: şəhər **Şamaxı**, sensorlar `S24-1..S24-3`, xəta ehtimalı **23%** (`429` + `503`).

```
mock API (localhost:8000)
   │  extract: timeout, retry (429/5xx/timeout), exp. backoff + jitter, Retry-After, generator ilə səhifələmə
   ▼
data/bronze/<tarix>/page_<n>.json          ← xam cavablar
   │  transform: tiplər, dublikat təmizliyi
   ▼
data/silver/date=<tarix>/readings.parquet
   │  aqreqasiya: sensor × gün
   ▼
data/gold/date=<tarix>/sensor_daily.parquet
   │  load: INSERT ... ON CONFLICT(sensor, day) DO UPDATE
   ▼
data/warehouse.db  → gold_sensor_daily
```

## Struktur

| Yol | Məzmun |
|---|---|
| `mock_api_w4.py` | Müəllimin fərdi API serveri (dəyişdirilməyib) |
| `src/extract.py` | Retry/backoff ilə extract, bronze |
| `src/transform.py` | Silver və gold Parquet |
| `src/load.py` | SQLite upsert |
| `src/pipeline.py` | CLI: bir gün və ya tarix aralığı |
| `scripts/idempotency_demo.sh` | Eyni günü 2 dəfə işə salıb `COUNT(*)`-u göstərir |
| `src/log_report.py` | `logs/pipeline.log`-dan REPORT.md üçün statistika |
| `dags/week4_M2026201208.py` | Airflow DAG: extract → transform → load |
| `logs/pipeline.log` | Pipeline logu (sübut) |
| `docs/` | API kəşfi, idempotentlik sübutu, Airflow çıxışları (mətn) |
| `REPORT.md`, `DECISIONS.md`, `AI_USAGE.md` | Hesabat, qərar jurnalı, AI istifadəsi |

## İşə salma

```bash
uv venv --python 3.12 .venv
VIRTUAL_ENV=.venv uv pip install -r requirements.txt \
  --constraint https://raw.githubusercontent.com/apache/airflow/constraints-2.10.5/constraints-3.12.txt

python mock_api_w4.py 2026201208          # ayrı terminalda

.venv/bin/python -m src.pipeline --date 2026-11-03
.venv/bin/python -m src.pipeline --start 2026-11-01 --end 2026-11-07
.venv/bin/python -m src.pipeline --date 2026-11-03 --max-retries 2 --base-delay 1
.venv/bin/python -m src.log_report
sqlite3 data/warehouse.db "SELECT COUNT(*) FROM gold_sensor_daily"
```

### Airflow

```bash
source airflow_env.sh                      # AIRFLOW_HOME=.airflow, dags_folder=dags/, venv PATH
airflow db migrate
airflow dags test week4_M2026201208 2026-11-03
airflow dags backfill week4_M2026201208 -s 2026-11-01 -e 2026-11-07
airflow standalone                          # UI: http://localhost:8080 (şifrə: .airflow/standalone_admin_password.txt)
```

> **macOS qeydi:** `setproctitle>=1.3` fork edilən task prosesində (`darwin_set_process_title` → CoreFoundation)
> 100% CPU ilə asılıb qalır, nəticədə backfill heç vaxt bitmir. Həll: `uv pip install "setproctitle==1.2.3"`. Linux-da lazım deyil.

Retry parametrləri mühit dəyişənləri ilə də dəyişir: `W4_MAX_RETRIES`, `W4_BASE_DELAY_S`, `W4_MAX_DELAY_S`, `W4_TIMEOUT_S`.

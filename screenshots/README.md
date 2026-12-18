# Ekran görüntüləri

Terminal görüntülərində `whoami`, `date` və ID (`M2026201208`) görünür. Airflow görüntülərində DAG adı `week4_M2026201208`-dir.

| Fayl | Nə göstərir | Əmr |
|---|---|---|
| `01_api_server.png` | Fərdi API: şəhər=Şamaxı, sensor sayı=3 | `python3 mock_api_w4.py 2026201208` |
| `02_curl_headers.png` | `200`, `429` + `Retry-After: 2`, `503` | `curl -si ".../v1/readings?date=2026-11-03"` × 15 |
| `03_idempotency.png` | Eyni gün 2 dəfə: `COUNT(*)` 21 → 21 → 21 | `scripts/idempotency_demo.sh 2026-11-05` |
| `04_airflow_graph.png` | Qraf: extract → transform → load (run 2026-11-07, hamısı success) | Airflow UI → Graph |
| `05_airflow_runs.png` | Backfill 2026-11-01 … 11-07: 7 run, "Total success 7" | Airflow UI → Grid / Details |
| `06_airflow_task_log.png` | `extract` logu (2026-11-05): `503 → RETRY wait_s=0.480 → 200` | Airflow UI → Logs |
| `07_log_report.png` | REPORT.md rəqəmləri `logs/pipeline.log`-dan | `python -m src.log_report` |

Airflow UI görüntüləri `airflow webserver` (yalnız 127.0.0.1) üzərindən headless Chrome ilə çəkilib. Scheduler işləmədiyi üçün sarı xəbərdarlıq görünür: backfill CLI ilə edilib, scheduler lazım deyil.

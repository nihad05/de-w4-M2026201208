# Ekran görüntüləri — yoxlama siyahısı

Hər terminal görüntüsündə `whoami`, `date` və ID (`M2026201208`) görünməlidir.

| Fayl | Nə göstərir | Əmr |
|---|---|---|
| `01_api_server.png` | Server, şəhər=Şamaxı, sensor sayı=3 | `whoami; date; echo ID=M2026201208; python mock_api_w4.py 2026201208` |
| `02_curl_headers.png` | `429` + `Retry-After` | `curl -i "http://localhost:8000/v1/readings?date=2026-11-03"` (bir neçə dəfə) |
| `03_idempotency.png` | `COUNT(*)` iki run-dan sonra dəyişmir | `scripts/idempotency_demo.sh 2026-11-03` |
| `04_airflow_graph.png` | DAG `week4_M2026201208` qraf görünüşü | UI → DAG → Graph |
| `05_airflow_runs.png` | 7 uğurlu backfill run-ı | UI → DAG → Grid |
| `06_airflow_task_log.png` | Bir taskın logu (`RETRY` sətirləri ilə) | UI → `extract` → Logs |
| `07_log_report.png` | REPORT.md rəqəmləri | `python -m src.log_report` |

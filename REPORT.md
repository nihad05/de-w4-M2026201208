# REPORT.md — Həftə 4: Etibarsız API-dən idempotent pipeline

**Tələbə ID:** M2026201208 · **Qrup:** M656a · **DAG:** `week4_M2026201208`
**Fərdi API:** `python mock_api_w4.py 2026201208` → şəhər **Şamaxı**, sensor sayı **3** (`S24-1`, `S24-2`, `S24-3`), `FAIL = 0.23`

Bütün rəqəmlər [`logs/pipeline.log`](logs/pipeline.log)-dan götürülüb. Onları yenidən hesablamaq üçün:
`.venv/bin/python -m src.log_report` (çıxış: [`docs/log_report.txt`](docs/log_report.txt)).

## 1. API-nin kəşfi

Tam terminal çıxışı: [`docs/api_exploration.txt`](docs/api_exploration.txt).

- Bir günün datası: 3 sensor × 24 saat = **72 sətir**. `per_page=20` ilə **4 səhifə** (20 + 20 + 20 + 12); 5-ci səhifə boş `items: []` qaytarır.
- Gördüyüm status kodları: **`200`**, **`429 Too Many Requests`** (`Retry-After: 2` başlığı ilə), **`503 Service Unavailable`**.
- 100 sorğuluq nümunə: `71 × 200`, `11 × 429`, `18 × 503` (gözlənilən: ≈77% / 7.7% / 15.3%).

## 2. Log statistikası (`logs/pipeline.log`)

Log aşağıdakı run-ları əhatə edir: idempotentlik sübutu (2026-11-03, 2 dəfə), `airflow dags test` (2026-11-03),
Airflow backfill (2026-11-01 … 2026-11-07, 7 run), müdafiə üçün sınaq `--max-retries 0` (2026-11-04), bərpa run-ı (2026-11-04)
və ekran görüntüsü üçün idempotentlik demosu (2026-11-05, 2 dəfə).

| Göstərici | Dəyər | Logda necə axtarmaq olar |
|---|---|---|
| Cəmi HTTP sorğu | **70** | `grep -c "REQUEST" logs/pipeline.log` |
| `200` | 53 | `grep -c "status=200"` |
| `429` | **4** | `grep -c "status=429"` |
| `503` | **13** | `grep -c "status=503"` |
| Timeout / connection error | 0 | `grep -c "status=ERR"` |
| Təkrar cəhd (retry) | **16** (12 × `503`, 4 × `429`) | `grep -c "RETRY"` |
| Təslim olma (`GIVE_UP`) | 1: yalnız `--max-retries 0` sınağında | `grep "GIVE_UP"` |
| **Ən uzun gözləmə** | **2.440 s** | `RETRY date=2026-11-03 page=1 attempt=2 reason=429 wait_s=2.440` |

Müşahidələr:
- 17 xətadan 16-sı retry ilə bərpa olundu. Yeganə uğursuzluq retry-ı qəsdən söndürdüyüm sınaqdır (`max_retries=0`).
- Ən uzun gözləmələrin hamısı `429`-dandır: `Retry-After: 2` + `uniform(0, 0.5)` jitter → 2.0–2.5 s.
  `503` üçün full-jitter backoff ilk cəhddə 0–0.5 s, ikincidə 0–1 s arasında gözləyir.
- Faktiki xəta tezliyi: (4 + 13) / 70 ≈ 24%. Kiçik seçmə üçün gözlənilən 23%-ə yaxındır.

## 3. İdempotentlik sübutu

Tam çıxış: [`docs/idempotency_proof.txt`](docs/idempotency_proof.txt) (`scripts/idempotency_demo.sh`), ekran: [`screenshots/03_idempotency.png`](screenshots/03_idempotency.png) (2026-11-05: 21 → 21 → 21).

```
COUNT(*) əvvəl: 0
run 1 → LOAD_DONE date=2026-11-03 rows=3 count_before=0 count_after=3
run 2 → LOAD_DONE date=2026-11-03 rows=3 count_before=3 count_after=3
```

Backfill zamanı 2026-11-03 artıq yüklənmişdi, yenə də `count_before=9 count_after=9` oldu, yəni upsert dublikat yaratmadı.
7 gün × 3 sensor = **21 sətir**, gold cədvəlinin son `COUNT(*)`-u da **21**-dir.

## 4. Airflow

Ekranlar: [qraf](screenshots/04_airflow_graph.png), [7 uğurlu run](screenshots/05_airflow_runs.png), [extract task logu](screenshots/06_airflow_task_log.png).


- DAG: [`dags/week4_M2026201208.py`](dags/week4_M2026201208.py) — `extract >> transform >> load`, `op_kwargs={"day": "{{ ds }}"}`,
  `retries=3`, `retry_delay=10s`, `retry_exponential_backoff=True`, `max_active_runs=1`.
- `airflow dags test week4_M2026201208 2026-11-03` → [`docs/airflow_dags_test.txt`](docs/airflow_dags_test.txt).
- `airflow dags backfill week4_M2026201208 -s 2026-11-01 -e 2026-11-07` → **7 run, hamısı `success`**:
  [`docs/airflow_runs.txt`](docs/airflow_runs.txt), [`docs/airflow_backfill.txt`](docs/airflow_backfill.txt).
- Bir taskın logu (extract, 2026-11-05): [`docs/airflow_task_log_extract_2026-11-05.txt`](docs/airflow_task_log_extract_2026-11-05.txt).
  Burada `503 → RETRY wait_s=0.480 → 200` ardıcıllığı görünür.

## 5. Gold nəticələri: PM2.5 həddini (> 35) ən çox aşan sensor və gün

Tam cədvəl: [`docs/gold_table.txt`](docs/gold_table.txt).

| Yer | Sensor | Gün | PM2.5 > 35 saat | Maks. PM2.5 |
|---|---|---|---|---|
| **1** | **S24-1** | **2026-11-01** | **8** | 49.1 |
| 2 | S24-3 | 2026-11-05 | 7 | 65.0 |
| 3 | S24-3 | 2026-11-02 | 7 | 55.8 |
| 4 | S24-2 | 2026-11-07 | 7 | 47.8 |

Ən yüksək tək ölçmə: **S24-1, 2026-11-04, PM2.5 = 70.9**, amma həmin gün həddi cəmi 4 saat aşıb.

Yoxlama: `S24-1 / 2026-11-03` üçün gold dəyərləri (orta 12.50 °C, maks. 52.5, 3 saat) bronze JSON-dan `jq` ilə ayrıca hesablanıb və üst-üstə düşür.

## 6. Müdafiə üçün: parametr dəyişəndə nə olur?

| Dəyişiklik | Gözlənilən nəticə | Yoxlanış |
|---|---|---|
| `--max-retries 0` | İlk `429`/`503`-də `GIVE_UP` + `RetriesExhausted`; Airflow-da task `up_for_retry` olur. Əvvəlki tam bronze qovluğu toxunulmaz qalır (staging → swap) | Logda `GIVE_UP date=2026-11-04 page=2 attempts=1 last=503` |
| `--max-retries 2` | Bir səhifənin uğursuz olma ehtimalı `0.23³ ≈ 1.2%`; 4 səhifəlik gündə ≈ 4.8% | — |
| `FAIL` → 0.5 (`mock_api_w4.py`) | Retry sayı ≈ 1 / səhifə, `max_retries=6` ilə uğursuzluq `0.5⁷ ≈ 0.8%` / səhifə | — |
| `--base-delay 2 --max-delay 30` | Ümumi gözləmə uzanır, sorğu sayı dəyişmir | — |

## 7. Maraqlı məsləhətlərdən öyrəndiklərim

- **`curl -i`**: `429` cavabında `Retry-After: 2` başlığını görəndə retry kodunda bu başlığı oxumağın vacib olduğunu başa düşdüm.
- **`jq`**: `jq '.items | length'` ilə səhifə ölçülərini (20/20/20/12/0) Python yazmadan tapdım; `jq -s` ilə gold hesabını yoxladım.
- **`airflow dags test`**: DAG-ı scheduler-siz bir prosesdə işlədir. macOS-da `fork` edilən task prosesinin `setproctitle`-də asılıb qaldığını
  (`sample <pid>` ilə stack-i gördüm) yalnız backfill zamanı tapdım. `dags test`-də fork olmadığı üçün problem görünmürdü.
  Həll: macOS-da `setproctitle==1.2.3`.
- **Jitter haqqında sual**: minlərlə klient eyni anda "2 s gözlə" alıb eyni anda qayıtsa, server yenidən sıçrayışlı yük alır və yenə `429` qaytarır
  ("thundering herd"). Jitter qayıdışları zaman oxu boyunca səpələyir.

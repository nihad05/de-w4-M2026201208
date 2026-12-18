# AI_USAGE.md — Süni intellektdən istifadə

**Alət:** Claude Code (Anthropic, Claude Opus model), terminalda agent rejimində.

## Harada və necə istifadə olundu

| Hissə | AI nə etdi | Mən nə etdim / yoxladım |
|---|---|---|
| Layihə strukturu | `src/`, `dags/`, `logs/` qovluqlarını və modul bölgüsünü təklif etdi | Tapşırığın "Təhvil" bölməsi ilə tutuşdurdum |
| `src/extract.py` | Generator ilə səhifələmə, status qərarı, backoff + jitter, `Retry-After` kodunu yazdı | Hər status kodunun hansı qola düşdüyünü, `max_retries` hesabını yoxladım |
| `src/transform.py` | Silver tipləri və gold aqreqasiyasını yazdı | Gold rəqəmlərini bronze JSON ilə əl ilə tutuşdurdum |
| `src/load.py` | SQLite `ON CONFLICT` upsert-i yazdı | Eyni günü iki dəfə işə salıb `COUNT(*)`-u yoxladım |
| `dags/week4_M2026201208.py` | DAG-ı yazdı | `airflow dags test` və backfill ilə yoxladım |
| `src/log_report.py` | Log faylından statistikanı çıxaran skripti yazdı | REPORT.md-dəki rəqəmlər bu skriptin çıxışından götürülüb |
| `DECISIONS.md`, `REPORT.md` | Mətnin qaralamasını hazırladı | Rəqəmləri və əsaslandırmanı öz run-larımla yoxladım |

## Şifahi müdafiəyə hazırlıq — izah edə bilməli olduğum əsas yerlər

- `fetch_page`: niyə `429/5xx/Timeout` təkrarlanır, `404` isə yox.
- `backoff_delay`: `uniform(0, min(cap, base·2^(n-1)))` — full jitter nədir və niyə lazımdır.
- `retry_after_seconds`: `Retry-After` həm saniyə, həm HTTP-tarix formatında ola bilər.
- `iter_pages`: generator boş səhifə və ya `len(items) < per_page` gələndə dayanır.
- `INSERT ... ON CONFLICT(sensor, day) DO UPDATE` — niyə `COUNT(*)` dəyişmir.
- Retry parametrini dəyişmək: `python -m src.pipeline --date 2026-11-03 --max-retries 0`
  və ya `W4_MAX_RETRIES=0` (Airflow üçün mühit dəyişəni). API xəta ehtimalı: `mock_api_w4.py`-da `FAIL` sətri.

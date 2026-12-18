# DECISIONS.md — Qərar jurnalı (Tələbə ID: M2026201208)

Fərdi API: `python mock_api_w4.py 2026201208` → şəhər **Şamaxı**, sensorlar `S24-1`, `S24-2`, `S24-3`,
xəta ehtimalı `FAIL = 0.15 + (2026201208 % 10)/100 = 0.23` (≈7.7% `429`, ≈15.3% `503`).

> Qeyd: tələbə ID-si `M2026201208` hərflə başlayır, `mock_api_w4.py` isə `int(sys.argv[1])` edir,
> ona görə server ID-nin rəqəm hissəsi ilə (`2026201208`) işə salınır. Repo və DAG adında tam ID istifadə olunur.

---

## Q1. Retry sayı və gecikmə

**Qərar.**
- `timeout = 5 s` (hər sorğu üçün; localhost-da cavab < 10 ms gəlir, 5 s yalnız asılıb qalmanı kəsir).
- Status koduna görə qərar:
  - `200` → qəbul et;
  - `429`, `500`, `502`, `503`, `504`, `Timeout`, `ConnectionError` → **təkrar cəhd**;
  - digər `4xx` (məs. `400`, `404`) → **dərhal xəta**, təkrarlamaq mənasızdır (sorğunun özü səhvdir).
- `max_retries = 6` (bir səhifə üçün ən çox 7 cəhd).
- Gecikmə: **eksponensial backoff + full jitter**: `wait = uniform(0, min(10, 0.5 · 2^(attempt-1)))`.
- `429` gələndə **`Retry-After`-ə hörmət**: `wait = Retry-After + uniform(0, 0.5)`. Server "2 s gözlə" deyirsə,
  ondan tez qayıtmırıq; kiçik jitter isə bütün klientlərin eyni millisaniyədə qayıtmasının qarşısını alır.
- İkinci qat: Airflow task səviyyəsində `retries=3`, `retry_delay=10s`, `retry_exponential_backoff=True`.
  Daxili retry tükənsə (`RetriesExhausted`), Airflow bütün taskı təkrar işə salır.

**Niyə 6?** Bir cəhdin uğursuz olma ehtimalı 0.23-dür. 7 ardıcıl uğursuzluq ehtimalı
`0.23^7 ≈ 3.4·10⁻⁵`. Gündə 4 səhifə var → bir günün uğursuz olma ehtimalı ≈ `1.4·10⁻⁴`.
Ən pis halda gözləmə cəmi `0.5+1+2+4+8+10 ≈ 25.5 s`-dir (jitter ilə orta hesabla bunun yarısı), DAG-ı uzun saxlamır.

**Rədd edilən alternativlər.**
| Alternativ | Niyə rədd edildi |
|---|---|
| Sabit gecikmə (`sleep(2)`) | Bütün klientlər eyni ritmdə qayıdır → "thundering herd"; server yüklənmədən çıxa bilmir. |
| Jitter-siz eksponensial backoff | Eyni anda xəta alan minlərlə klient yenə də eyni anlarda (1, 2, 4 s…) qayıdır. Jitter sorğuları zamana səpələyir. |
| Sonsuz retry | API həqiqətən çöksə, task heç vaxt bitmir və Airflow slotunu bloklayır. Limitli retry + Airflow retry daha şəffafdır. |
| `Retry-After`-i nəzərə almamaq | Server açıq şəkildə nə qədər gözləməyi deyir; ondan tez qayıtmaq yenə `429` deməkdir və cəhd boşa gedir. |
| `tenacity` kitabxanası | Retry məntiqi (status qərarı, `Retry-After`, loglama) kodda açıq görünsün deyə əl ilə yazıldı; şifahi müdafiədə izah etmək asandır. |

---

## Q2. İdempotentlik üsulu

**Qərar.** Eyni günü N dəfə işə salmaq eyni nəticəni verir. Hər qatda belə təmin olunur:
- **Bronze:** səhifələr əvvəl `data/bronze/.<tarix>.staging/`-ə yazılır, bütün səhifələr uğurla gəldikdən sonra köhnə
  `data/bronze/<tarix>/` silinir və staging qovluğu onun yerinə `rename` olunur. Extract yarıda qırılsa (retry-lar tükənsə),
  əvvəlki tam bronze toxunulmaz qalır. Hər fayl da əvvəl `.tmp`-yə yazılıb atomik `rename` olunur.
- **Silver/Gold Parquet:** `date=<tarix>` partisiyası tam üzərinə yazılır (overwrite), `(sensor, ts)` üzrə dublikatlar atılır.
- **Gold cədvəl (SQLite):** `PRIMARY KEY (sensor, day)` + `INSERT ... ON CONFLICT(sensor, day) DO UPDATE SET ...` (upsert).
  Eyni gün ikinci dəfə yüklənəndə sətir sayı dəyişmir, yalnız dəyərlər (və `loaded_at`) yenilənir.
  Sübut: `logs/pipeline.log`-dakı `LOAD_DONE ... count_before=… count_after=…` sətirləri və `screenshots/`.

**Rədd edilən alternativlər.**
| Alternativ | Niyə rədd edildi |
|---|---|
| Sadə `INSERT` (append) | Təkrar run dublikat yaradır, `COUNT(*)` artır; PK olduqda isə ikinci run xəta ilə dayanır. |
| `DELETE WHERE day=?` + `INSERT` | İşləyir, amma iki əməliyyatdır; tranzaksiya unudulsa ara vəziyyətdə gün boş görünür. Upsert tək ifadədir. |
| `INSERT OR REPLACE` | Konflikt zamanı sətri **silib** yenidən yazır (rowid dəyişir, `ON DELETE` triggerləri işləyir); `ON CONFLICT DO UPDATE` yalnız sütunları yeniləyir. |
| Bronze-a append (`page_<n>_<timestamp>.json`) | Hər run yeni fayllar əlavə edir, transform köhnə + yeni datanı birlikdə oxuyub dublikat yaradır. |

---

## Q3. Partisiyalama

**Qərar.** Bütün qatlar **gün** üzrə partisiyalanır:
`data/bronze/<YYYY-MM-DD>/page_<n>.json`, `data/silver/date=<YYYY-MM-DD>/readings.parquet`,
`data/gold/date=<YYYY-MM-DD>/sensor_daily.parquet`. Gold cədvəlinin açarı da `(sensor, day)`-dir.

**Niyə?** API datanı günə görə verir (`date=` parametri), Airflow da hər run-a bir `ds` (gün) verir.
Partisiya = bir DAG run = bir iş vahidi. Backfill və ya təkrar run yalnız öz gününə toxunur, qonşu günlərə yox.
`date=<…>` formatı (Hive-style) pandas/pyarrow/DuckDB tərəfindən avtomatik partisiya sütunu kimi tanınır.

**Rədd edilən alternativlər.**
| Alternativ | Niyə rədd edildi |
|---|---|
| Bütün günlər üçün tək Parquet faylı | Bir günü yenidən işlətmək üçün bütün faylı oxuyub yenidən yazmaq lazımdır; paralel run-lar bir-birinin yazdığını silə bilər. |
| Sensor üzrə partisiya | Gündə 3 sensor × 24 sətir — çoxlu kiçik fayl; sorğular isə günə görə gedir. |
| Saat üzrə partisiya | API saatlıq sorğu dəstəkləmir; həddən artıq kiçik fayllar. |

---

## Q4. Saxlama mühərriki: SQLite

**Qərar.** Gold cədvəli `data/warehouse.db` (SQLite). Python-un standart kitabxanasıdır, server tələb etmir, `ON CONFLICT` dəstəkləyir.

**Rədd edilən alternativ.** PostgreSQL — real layihədə daha uyğundur, amma bu tapşırıq üçün əlavə server/şifrə idarəsi tələb edir
(`.env` repoya yüklənmir). DuckDB — analitika üçün güclüdür, lakin eyni faylı Airflow task-ları və CLI eyni vaxtda açanda kilid məsələsi yaranır.

# Seismic Pulse — Durum ve eksikler

> Bu dosya her çalışma oturumunun sonunda güncellenir. Yeni oturum buradan başlar.
> Plan: `docs/ROADMAP.md` · Spec: `Seismic_Pulse_Term_Project.pdf` · Teslim + sunum: **30 Aralık 2026**.

**Son güncelleme:** 4 Aralık 2026 · Branch: `faz0-dogrulama` (fork `mertcoder/seismic-pulse`) · Asıl repoya henüz PR açılmadı.

## 1. Fazlar

| Faz | Plan | Durum | Kanıt |
|---|---|---|---|
| 0 — Kurulum + spike | 3–6 Ara | ✅ Bitti (2 küçük eksik, §3) | `results/spike-dev-2026-12-04/` |
| 1 — Ortak altyapı | 7–8 Ara | ✅ Bitti (erken) | `results/faz1-dev-2026-12-04/` |
| 2 — UC1 istasyon trigger'ları | 9–12 Ara | ✅ Kod + Dev tier (resmi sonuç tam tier'de) | `results/faz2-dev-2026-12-04/` |
| 3 — UC2 adaylar + eşleştirme | 13–15 Ara | ✅ Kod + Dev tier (resmi sonuç tam tier'de) | `results/faz3-dev-2026-12-04/` |
| İnceleme 1 (Faz 0–3) | — | ✅ Bulgular düzeltildi | `results/review-fixes-2026-12-04/` |
| 4 — UC3 bölge profilleri + tahmin | 16–18 Ara | ✅ Bitti; mevcut kodla tekrar koşulmalı (S4) | `results/faz4-dev-2026-12-04/` |
| İnceleme 2 (Faz 0–4, ayrı ajan) | — | ✅ Kritik bulgu yok; düzeltmeler `206696f` | §3 "İnceleme 2" |
| 5 — UC4 erken büyüklük + ML platformu | 19–21 Ara | ✅ Kod + Dev tier; eksikler S1–S6 | `results/faz5-dev-2026-12-04/` |
| 6 — Tam veri + 5 deney | 22–26 Ara | ⏳ Sıradaki | — |
| 7 — Rapor, paket, demo | 27–29 Ara | ☐ | — |

## 2. Neler var (kod)

| Parça | Dosya | Not |
|---|---|---|
| Launcher (live/bounded tek giriş) | `flink-job/.../Launcher.java`, `RunConfig.java` | Offset'ler başta sabitlenir; bounded kaydedilen son offset'te durur; `--start/--end` Kafka timestamp'i; run_id benzersiz; `--resume` yalnız savepoint/checkpoint ile |
| Tek pipeline grafiği | `Pipeline.java` | `--uc 1,2,3,4` (UC2 için UC1, UC4 için UC2 zorunlu); `--uc 3` tek başına waveform okumaz |
| UC1 | `uc1/Uc1.java`, `Uc1Operator.java`, `StationState.java`, `Uc1Params.java`, `TriggerEvent.java`, `PwaveFeature.java` | Kursun `reference_uc1`'i birebir; keyBy(partition); triggers + station_health + late_chunks; trigger başına 3 s P penceresi → Pd/τc |
| UC2 | `uc2/Uc2Engine.java`, `Uc2Operator.java`, `Uc2Params.java`, `CatalogMsg.java`, `CatalogDeserializer.java`, `PreliminaryEvent.java` | Tek anahtarlı event-time ajandası (watermark − 10 s); association + scorer'la aynı eşleştirme; REVISED 600 s debounce; UC4'e PRELIMINARY ve etiket yan çıktıları |
| Katalog kaynağı | `Launcher.java` | Paralellik 1; başlangıç `uc3.warmup_from` (2018-07-04) ya da `--catalog-start`; `--catalog-topic none` → katalogsuz (eğitim koşusu) |
| UC3 | `uc3/Uc3Engine.java`, `Uc3Operator.java`, `Cells.java`, `Uc3Params.java`; `features/f1/cell_rates.csv` (`py/uc3_static.py`) | Son sürüm haritası, slot başına 140 hücre × 8 özellik, tahmin + base-rate, t + 14 g etiket |
| UC4 | `uc4/Uc4Engine.java`, `Uc4Operator.java`, `Uc4Params.java` | PRELIMINARY + ilk 3 istasyonun P özellikleri → mean_log_pd / mean_tauc / mean_log_dist → M̂, alert ≥ 4,0, üç wall-clock alanı; COMPLETE / INCOMPLETE (60 s) / INVALID |
| Ortak ML platformu | `ml/Model.java`, `DelayedLabelJoin.java`, `MlRecords.java`, `PredictionEvent.java`, `LabelEvent.java`; `py/ml_platform.py`, `scripts/publish_ml.sh` | Tek JSON biçimi ve skorlama (Java = Python); predictions / labels / evaluation (model_name partition); training_sets + model_registry (Python yazar, HDFS + Hive) |
| Eğitim | `py/uc3_train.py`, `py/uc4_train.py`, `py/training_producer.py`; `models/forecast_m3_7d/v1.json`, `models/eew_magnitude/v1.json` | Modeller jar'a gömülür; sürümün üzerine yazılmaz; sha256 experiment_runs'ta |
| Reconciliation | `py/reconcile.py` | Tüm sözleşme tabloları (UC1–UC4 + ML); deterministik anahtarlar; farklar sınıflandırılır (kuyruk / açıklanamayan) — deney 1'in aracı |
| Watermark | `common/HeartbeatWatermarks.java`, `PartitionClock.java` | Heartbeat güdümlü, L + 2 s geride; withIdleness kapalı |
| Kurallar | `rules/v1.yaml`, `common/Rules.java` | Spec eşikleri; jar'a gömülü; sha256 experiment_runs'ta |
| Sözleşme sink'leri | `common/Contract.java`, `ContractSink.java`, `CheckpointOrIdleRollingPolicy.java` | Live → Avro; bounded → Parquet (aynı kolonlar + `*_ts`); checkpoint'te ve 5 s boşta dosya kapanır |
| experiment_runs | `common/ExperimentRuns.java` | Koşu başına tek Parquet; job'dan önce yazılır, bounded bitişte yalnız end_time |
| Hive | `infra/hive/contract.hql`, `repair.hql`, `uc2_acceptance.hql`, `uc3_acceptance.hql`, `uc4_acceptance.hql`, `spike.hql` | Live Avro + `*_bounded` Parquet ikizleri; kabul sorguları |
| Script'ler | `infra/compose.sh`, `run-job.sh`, `flink-run.sh`, `recover.sh`; `scripts/score.sh`, `hive.sh`, `export.sh`, `load_catalog_csv.sh`, `publish_ml.sh`, `prefetch_waveforms.py` | |
| Testler | `mvn test` (39 test) | Spike, kurs test vektörleri, kurallar + sözleşme, sink'ler, UC1 fixture'ları (10 vaka × saf + Flink), health boşlukları, P penceresi, UC2 motoru (8), UC3 (4), model skorlama, gecikmeli etiket join'i (2), UC4 motoru (3) |

## 3. Eksikler — spec'e göre kontrol listesi

### Spec denetimi (Faz 0–5, ROADMAP'e değil doğrudan PDF'e göre; 4 Ara)
Önemli: spec "Dev tier (develop here; **results on the full tier**)" diyor. UC1, UC2, UC4'ün kabul sayılarının hepsi
şu an Dev tier'den; resmi sonuçlar henüz yok. "✅ Bitti" = kod + Dev tier doğrulaması.

| # | Spec | Durum | Öneri |
|---|---|---|---|
| S1 | §5 "live run … writing Avro **and Kafka topics**"; §3 diyagramı: seis.triggers, seis.candidates, seis.catalog.events, seis.predictions | ❌ Kafka çıktısı yok (yalnız HDFS). Alarm, dosya checkpoint'te kapanınca (60 s) görünür; `emitted_wall_ms` yayın anı değil. Demo'da "triggers and candidates arriving" için de lazım | Live modda KafkaSink: seis.triggers, seis.candidates, seis.predictions (AT_LEAST_ONCE, düşük gecikme; garanti deney 4'te tartışılır) |
| S2 | §5.6 "every run writes one row to experiment_runs"; §7 "every row carries a run_id"; §4.5 eğitim bir bounded job | ❌ Python eğitimlerinin run_id'si ve experiment_runs satırı yok; training_sets / model_registry'de `run_id` kolonu yok (source_run_id / training_run_id var) | Eğitim run_id'si (run_kind = train), aynı şemayla experiment_runs satırı, iki tabloya run_id |
| S3 | §4.5 training sets + registry (iki model) | ❌ forecast_m3_7d v1 kaydı yok | Özellik koşusunu tekrarla, kaydet (model JSON sha256 aynı kalmalı) |
| S4 | §2.3 "fixed": UC3 warm-up 2019-06-04 | ⚠ Sapma: `uc3.warmup_from` 2018-07-04. Ayrıca Faz 4 kanıtları (`uc3-live-2`) eski ayarla (2019-06-04) üretildi; `206696f` (warm-up + live slot_start BIGINT) sonrası UC3 hiç koşulmadı | Karar: resmi koşular spec'teki 2019-06-04 ile, 1 yıl `--catalog-start` ile ek varyant (etkisi ölçülür) — ya da sapma korunur. Her iki durumda UC3 live + bounded + scorer tekrar |
| S5 | UC4 kabul: "MAE on 2018"; §8.3 resmi metrikler kurs scorer'ından | ⚠ 2018 MAE yalnız Python doğrulama bölmesinden (28 satır, P pick süzgeçli) | Eğitim topic'inin 2018 kısmını katalog + model v1 ile bounded koş → scorer `--start 2018 --end 2019` (MAE, hits/misses) |
| S6 | UC4 "report excluded events by magnitude and station" | ⚠ Kısmi (neden sayıları, kaçan olaylar büyüklüğe göre, P uyuşmazlığı istasyona göre) | Olay bazında tablo: büyüklük × neden, istasyon |
| S7 | §3.2 iki producer aynı `--wall-zero` ile adımlı; §3.3 replay set proje boyunca Kafka'da | ⚠ Dev koşularında katalog `--speed max`, topic'ler her koşuda silinip yeniden basılıyor | Tek `seis.catalog.feed`: `--start 2000-01-01 --align-at 2019-07-04 --pace-until 2019-07-18` (geçmiş hızlı, 14 gün adımlı); 14 günlük kanonik waveform topic'i bir kez basılıp saklanır; deney koşuları (speed 1, jitter 5) ayrı topic'lerde |
| S8 | §3.3 "measure on the Dev tier first" | ✅ (4 Ara) | Dev tier günü Kafka'da 188,6 MB (5 istasyon) → tam set ≈ 21 GB (spec ~19 GB); katalog topic'i 196 MB |
| S9 | UC4 bütçesi "3 s window, up to 2 s chunking, L, processing" | ⚠ Risk: PRELIMINARY, UC2 ajandası watermark − 10 s ve watermark L + 2 s geride olduğu için en erken ilk trigger'lar + L + 12 s'de; "processing" ~10 s, lead time'ı ~10 s kısaltır | `--speed 1` öncesi kısa ölçüm; jitter ≤ L koşularında ajanda payını küçültme seçeneği |
| S10 | §6 "heartbeats plus your engine's setting (withIdleness)" | Rapor notu: withIdleness kapalı (live = bounded'ı bozuyordu), her partition saniyede heartbeat alıyor | Raporda gerekçe |
| S11 | §8.2 zip: "Avro schemas", "cluster and topic setup" | ⚠ Ek tabloların şemaları yalnız Java'da; topic kurulum scripti yok (producer'lar kuruyor) | `.avsc` dosyaları (testle Java'yla eşit tutulur) + `infra/topics.sh` |

### Hocaya sorulacaklar
- [ ] Kurs chunker'ı (`seismohelpers.miniseed_to_chunks`) 8 ms ızgara kayması yüzünden 2 s yerine 199 + 1 örneklik chunk
      üretiyor (Dev tier'in 5 istasyonunun hepsinde; mesaj sayısı ~2×). Bilinen/kabul edilen bir durum mu?
- [ ] Scorer `final_candidates` aynı rütbedeki satırlar (ör. iki REVISED) arasında zamana bakmıyor; eşitlikte dosya sırası
      belirliyor. REVISED satırlarını 600 s toplayarak etkiyi 2/651 eşleşmeye indirdik; kalanı scorer'ın yorumu.

### Faz 0'dan kalan
- [ ] Hive ekran görüntüleri (rapor için; şimdilik sorgu çıktıları metin).
- [ ] 14 gün × 40 istasyon miniSEED indirmesi (`scripts/prefetch_waveforms.py`, ~6–10 GB). Kalıcı bir makinede yapılmalı; bulut oturumu geçici.

### UC1 (15 puan) — Faz 2 ✅
- [x] Reorder buffer (L = 1 s / 5 s), dedupe, too-late, heartbeat sinyale girmez; band-pass + STA/LTA state'i; reset + 30 s warm-up
- [x] Dakikalık station_health; late_chunks
- [x] Kabul: 10/10 fixture vakası; Dev tier 2019-07-06 precision 0,401 / recall 0,384, trigger − pick medyan 100 ms; live = bounded
- [ ] Rapor için: L = 5 s ile aynı gün, tam tier koşusu ve scorer'ı (Faz 6); Hive ekran görüntüsü
- [ ] İsteğe bağlı: precision/recall iyileştirmesi — yalnız zaman kalırsa, v1 her zaman raporlanır

### UC2 (15 puan) — Faz 3 ✅
- [x] Associator, matcher (scorer kuralı), REVISED / UNMATCHED / geç katalog; iki girdi event-time ajandasında (live = bounded)
- [x] Kabul (Dev tier): matched rate 0,902, false/day 71, DISCARDED 0,293, time-to-match medyan 374 s; örnekler; yoğun saat live = bounded
- [ ] Tam tier ve 14 gün koşusu (Faz 6); katalog recall orada (Dev tier'de 0,27); Hive ekran görüntüleri

### UC3 (15 puan) — Faz 4 ✅
- [x] Son sürüm haritası, 140 hücre × 8 özellik, is_warmup, hücre oranları (f1), lojistik regresyon, base-rate, t + 14 g etiket
- [x] Kabul: revizyon fixture'ları 9/9; n_30d = Hive; Brier skill 2018 0,287 / 2019 0,281; kalibrasyon + Ridgecrest grafikleri; live = bounded
- [ ] v2 (deney 3): `rate_ratio_7d` ekstrapolasyonu yüzünden v1 en yoğun artçı günlerinde ~0 veriyor → log dönüşümlü özellikler
- [ ] UC3 v1'in training_sets / model_registry kaydı: özellik koşusu (`uc3-features-1`) HDFS sıfırlanınca kayboldu; Faz 6'da
      yeniden koşulup `uc3_train.py`'ye platform yazıcıları eklenmeli (UC4'teki gibi; model JSON'u değişmemeli, sha256 ile kontrol)
- [ ] Hive ekran görüntüleri

### UC4 (10 puan) — Faz 5 ✅ (gecikme kısmı Faz 6)
- [x] Trigger'dan sonraki 3 s'de Pd/τc (UC1 istasyon operatöründe); PRELIMINARY'de 3 istasyon + mean_log_dist; M̂; alert ≥ 4,0; üç wall-clock alanı
- [x] Eğitim: training window'ları aynı UC1 + UC2 + UC4 koduyla bounded (`uc4-train-features-3`); P pick ±1 s; dışlananlar raporu; 427 satır
- [x] MAE 2018 (doğrulama) 0,242; 2019 Dev tier günü 0,443; hits / misses / false alarms 12 / 60 / 6
- [x] Büyük depremler küçümseniyor: M7.1 → M̂ 4,72 (alarm verdi), M5.5 → 4,42; M ≥ 4 bias −0,45, M ≥ 5 −1,73
- [x] Live = bounded (uc4_features, predictions, labels, evaluation IDENTICAL)
- [ ] İki `--speed 1` penceresi (tam tier): 07-04 17:00–18:00 (M6.4), 07-06 02:45–03:45 (M7.1) → gecikme p50/p95, şehir başına lead time + kör bölge
- [ ] Gecikme bütçesi L = 1 s / 5 s (3 s pencere + ≤ 2 s chunk + L + UC2 ajanda payı 10 s + işlem)
- [ ] 2019 MAE'si tam tier 14 günlük live penceresinde (Faz 6)

### Ortak ML platformu (§4.5) — Faz 4–5 ✅
- [x] Model JSON + tek skorlama (Java = Python); predictions / labels / evaluation (model_name partition); gecikmeli etiket join'i (UC3 + UC4)
- [x] training_sets ve model_registry (HDFS + Hive) — eew_magnitude v1 kayıtlı
- [ ] forecast_m3_7d v1 kaydı (yukarıda, UC3)

### Kappa (15 puan)
- [x] Spike (4 madde) — `results/spike-dev-2026-12-04/`
- [x] Provenance: experiment_runs (rules_sha256, models_sha256, code_commit + dirty, replay bilgisi), run_id benzersiz
- [x] Reconciliation aracı tüm tablolar için (Dev tier'de UC1–UC4 IDENTICAL)
- [ ] Deney 1 — reconciliation: 14 gün live → bounded, tam tier, her fark sınıflandırılmış
- [ ] Deney 3 — v2: `rules/v2.yaml` (on 3.5) + bir modelin v2'si (yeni, default'lu alan); yeni consumer group; Hive'da v1/v2; Avro schema evolution; switch/rollback

### Robustness (20 puan) — Faz 6
- [ ] Deney 2 — geç veri: 1 gün × jitter 0/5 × L 1/5 s (Dev tier ön sonuçları `results/review-fixes-2026-12-04/`)
- [ ] Deney 4 — fault tolerance: M7.1 saatinde kill → `SAVEPOINT=… infra/run-job.sh … --resume`; Hive ile kayıp/tekrar yok; garanti adı; recovery süresi
- [ ] Deney 5 — performans: 14 gün `--speed max`, parallelism 1/2/4; iki `--speed 1` penceresinde latency; Avro vs Parquet bayt + sorgu süresi

### Rapor + demo (10 puan) — Faz 7
- [ ] Rapor: isim/numara, track gerekçesi, spike, deployment diyagramı, nasıl çalıştırılır, her kabul kontrolü ve deney için bölüm (run_id + scorer JSON + Hive ekran görüntüsü), zor veri problemleri, diğer track'ler, dürüst sınırlar, SCEDC/SCSN DOI
- [ ] Demo: kısa pencere replay → trigger/aday akışı → Hive sorgusu (prova + yedek video)
- [ ] Teslim .zip: kod, config, DDL, Avro şemaları, kural ve model JSON'ları

### İnceleme 2 (ayrı ajan, Faz 0–4) — bulgular ve durum
| Bulgu | Durum |
|---|---|
| reconcile: trigger kuyruğu live'ın son satırına göre; takılan kanal "kuyruk" görünebilir | ✅ kanal ilerlemesi (son health dakikası + 60 s) |
| Provenance: dirty kontrolü models/features'ı kapsamıyordu; model hash'i yok; feature_version elle | ✅ `206696f` |
| `--resume` checkpoint'siz başlayabiliyordu; bounded bitiş satırı offset'leri eziyordu | ✅ yalnız savepoint ile; bitişte yalnız end_time |
| §7: live region_profiles'ta slot_start BIGINT olmalı | ✅ |
| UC3 warm-up 30 gün: hours_since_m3 eğitimden farklı (ilk live slotunda 27 hücre) | ✅ `uc3.warmup_from` 2018-07-04 (spec sapması, raporda) |
| REVISED çok satırlı (2/651) | ⏳ hocaya soru |
| Live katalog adımlama: katalog topic'i `--speed max` basıldığı için live'da katalog dalga formundan önce gelir | ⏳ Faz 6 planı (§4) |
| UC3 v1 ekstrapolasyonu | ⏳ deney 3 (v2) |
| Eğitim/doğrulama arasında 7 g purge yok (UC3) | ⏳ v2'de |
| REVISED → eşleşmesiz kalan adayın etiketi geri çekilmiyor | ⏳ raporda sınır; zaman kalırsa düzeltme |

## 4. Açık riskler ve ortam notları

- **Ortam:** bulut oturumu geçici (container geri alınabilir). 14 günlük tam koşu ve deneyler kalıcı bir makinede yapılmalı. Her iş commit + push ile korunur.
- **Docker yeniden başlarsa:** `infra/recover.sh`. Kursun compose'unda HDFS ve metastore için volume yok: HDFS içeriği ve Hive tabloları silinir, Kafka topic'leri kalır. Uzun koşuların sonuçları hemen `scripts/score.sh` / `scripts/export.sh` ile dışarı alınmalı. Bu bulut ortamında `dockerd` izlenen bir arka plan görevi olarak başlatılmalı (2 saat sınırı).
- **Replay set planı (S7, Faz 6):**
  - Kanonik kaynak topic'ler bir kez, 14 günlük live koşuyla birlikte basılır ve proje boyunca silinmez:
    `seis.catalog.feed` = kursun producer'ı `--start 2000-01-01 --end 2020-01-15 --align-at 2019-07-04 --pace-until 2019-07-18`
    (geçmiş hızlı, 14 gün adımlı, sonrası hızlı; UC3 eğitimi de aynı topic'ten), `seis.waveform.chunks` = `--stations all`
    14 gün; ikisi aynı `--wall-zero` ile (`--speed 60` ya da `max`). Live job kataloğu `uc3.warmup_from`'dan (2019-06-04) okur.
  - Bugünkü `seis.catalog.feed` 2000→2020'yi `--speed max` basılmış hâliyle duruyor (Faz 4–5 koşuları); kanonik koşudan önce
    silinip yukarıdaki gibi yeniden basılacak. `seis.waveform.chunks`'ta Dev tier günü var; o da silinecek.
  - Kısa denemeler, `--speed 1` pencereleri ve jitter deneyi kendi topic'lerinde: `py/produce.py waveform|catalog --topic X`
    (kursun kodu, yalnız topic adı; replay_log satırına topic eklenir, `infra/run-job.sh` offset'i topic'le bulur).
    `scripts/latency_window.sh AD START END STATIONS` iki producer'ı aynı `--wall-zero` ile başlatır ve live job'ı koşar.
- **UC2 ikiye bölündü (S9):** tek operatörün watermark'ı katalogun da minimumuydu; adımlı katalogda (dakikada bir
  heartbeat) PRELIMINARY ve UC4 alarmı 60 s'ye kadar katalogu bekleyecekti. Artık association yalnız trigger'larla
  (`Uc2Associator`), eşleştirme katalogla (`Uc2Operator`); karar mantığı aynı motor, `Uc2SplitTest` eşitliği doğrular.
- **UC2 ajanda payı ve gecikme:** association watermark'ın 10 s gerisinde çalışıyor (jitter > L için). `--speed 1` pencerelerinde
  UC4 end-to-end gecikmesinin büyük kısmı bu pay + watermark gecikmesi (L + 2 s); gecikme bütçesinde ayrı kalem.
- **Komut zincirleri:** `grep ERROR` eşleşme bulamazsa 1 döner; `&&` zincirinde sonraki adımı (ör. topic silme) atlar. İlk `dev-uc4` koşusu bu yüzden iki günün verisiyle koştu ve geçersiz sayıldı.
- **Live koşu sırası:** experiment_runs satırı job gönderilirken yazılır. `replay_offset_ms` (UC4 lead time için şart) dolsun diye producer önce başlatılır (`--wall-zero` ileri bir an), log satırı yazılınca live job gönderilir.
- **Jitter > L:** jitter 5 s / L 1 s'de chunk'ların üçte biri geç, UC1 günde 2 trigger üretiyor (referans kuralın sonucu; deney 2'nin bulgusu).
- **REVISED satırları:** 600 s toplanır (`uc2.revision_debounce_s`); gerçek son kararlar `py/reconcile.py` → `candidates_final`.
- **Açık dosya / bellek:** FileSink dosyaları checkpoint'te ve 5 s boşta kapanır; Flink HDFS bloğu 16 MB (Faz 4'teki OOM ve "0 of 1 minReplication" hatalarının çözümü).
- **Küçük dosyalar:** 20 yıllık UC3 özellik koşusu 14 662 dosya (ort. 7 KB). Faz 6'da 14 günlük koşuda ölçülecek; gerekirse compaction.
- **Hive:** `scripts/hive.sh` beeline'ı `--force=true` ile çalıştırır. Şema değişince ilgili tabloyu DROP edip `contract.hql` + `repair.hql`.
- **Tek partition'lı topic'ler:** kaynağı paralellik 1 ile oku; split almayan alt görev live'da watermark'ı tutar.
- **Disk:** miniSEED cache ~10 GB, Kafka ~10–15 GB (ölçülecek; mesaj sayısı chunker yüzünden ~2×).

## 5. Kaldığın yerden devam

```bash
bash infra/compose.sh up -d --build          # Kafka, HDFS, Hive, Flink (Docker yeniden başladıysa: infra/recover.sh)
(cd flink-job && mvn test && mvn -DskipTests package)
python3 -m venv .venv && . .venv/bin/activate && pip install "obspy>=1.4" fastavro pyarrow confluent-kafka pytest numpy scikit-learn matplotlib
python course-assets-v1/course-assets-v1/producers/waveform_producer.py --stations dev \
    --start 2019-07-06T00:00:00Z --end 2019-07-07T00:00:00Z --speed max     # replay_log.jsonl'e yazar
python course-assets-v1/course-assets-v1/producers/catalog_producer.py --speed max   # UC2/UC3 için
infra/run-job.sh live    <run_id> --uc 1,2,4 --lateness-ms 1000 --model-versions eew_magnitude=v1
infra/run-job.sh bounded <run_id> --uc 1,2,4 --lateness-ms 1000 --model-versions eew_magnitude=v1
scripts/hive.sh -f infra/hive/repair.hql && scripts/score.sh <run_id> --uc 1,2,4
python py/reconcile.py export/seismic --live <live> --bounded <bounded> --tables <reconcile.py UC4 listesi>
```

**Sıradaki iş (Faz 6):**
1. Tam tier (40 istasyon) miniSEED: önce iki `--speed 1` penceresi (07-04 17:00–18:00, 07-06 02:45–03:45; küçük indirme),
   sonra 14 gün (kalıcı makinede).
2. Live katalog için `seis.catalog.feed` (canlı adımlı) + `seis.catalog.history` (§4).
3. `--speed 1` pencereleri → UC4 gecikme p50/p95, lead time + kör bölge, gecikme bütçesi (L = 1 / 5 s).
4. Deneyler: 1 reconciliation (14 gün), 2 geç veri, 3 v2 (rules on 3.5 + UC3 v2 log özellikler), 4 fault tolerance, 5 performans.
5. UC3 v1'i training_sets / model_registry'ye kaydet.

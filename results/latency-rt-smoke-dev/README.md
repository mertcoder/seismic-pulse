# Gerçek hızlı deneme, katalog dalga formuyla adımlı (6 Ara, branch faz0-dogrulama, bölünmüş UC2)

Koşu `rt-smoke-dev-live`: Dev tier (5 istasyon), 2019-07-06 03:14–03:26 (M7.1 03:19:53), `--speed 1`, L = 1 s,
UC2 ajanda payı 10 s (rules v1), model eew_magnitude v1. Katalog spec §3.2'deki gibi aynı `--wall-zero` ile adımlı:
`scripts/latency_window.sh rt-smoke-dev 2019-07-06T03:14:00Z 2019-07-06T03:26:00Z dev --lateness-ms 1000
--model-versions eew_magnitude=v1` (topic'ler seis.waveform.rt-smoke-dev / seis.catalog.rt-smoke-dev, katalog
2019-06-04 → 03:14 hızlı, sonra olay dakikası başına bir heartbeat). Çözümleme: `py/latency_report.py` → `latency.json`.

| Ölçüt (8 tahmin, 5 alarm) | p50 | p95 |
|---|---|---|
| alarm − 3. trigger (2019 zaman çizgisi) | 13,8 s | 14,1 s |
| scoring = emitted − ready | 8,2 s | 9,2 s |
| uçtan uca = emitted − 3. chunk varışı | 9,2 s | 10,2 s |
| özellik hazır − (3. trigger + 3 s) | 2,5 s | 2,9 s |

- Katalog adımlı olduğu hâlde alarmlar katalog heartbeat'ini (60 s'ye kadar) beklemedi: association yalnız trigger
  watermark'ıyla ilerliyor (bölünmüş UC2, `77892fc`). Alarm − 3. trigger ≈ 3 s pencere + ≤ 2 s chunk + L + watermark
  payı 2 s + ajanda payı 10 s; ajanda payı 0 olsaydı ~10 s daha erken.
- Türetilmiş topic'ler = HDFS: seis.triggers 84 = 84, seis.candidates 25 = 25, seis.predictions 8 = 8.
- Dev tier (5 istasyon) ve kısa pencere: lead time için tam tier gerekir; bu koşu yalnız yapı denemesi.

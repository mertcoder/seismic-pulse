# Avro şemaları (teslim paketi, spec §8.2)

Koddaki şemaların (`flink-job/.../common/Contract.java`, `ExperimentRuns.java`) birebir kopyası;
`SchemaFilesTest` ikisini karşılaştırır. Kod değişince: `cd flink-job && mvn test -Dtest=SchemaFilesTest -Dcontract.write=true`.

- `<tablo>.avsc`: live koşunun Avro dosyaları (`/seismic/live/<tablo>/`). Kursun dört sözleşme şeması aynen;
  `candidates_avro`'ya ek kolon `state_event_ms`.
- `<tablo>.parquet.avsc`: bounded koşunun Parquet dosyalarının Avro şeması (`/seismic/bounded/<tablo>/`): aynı kolonlar +
  her zaman alanının TIMESTAMP ikizi (`*_ts`); `region_profiles_pq.slot_start` Parquet'te doğrudan TIMESTAMP.
- `experiment_runs.parquet.avsc`: koşu başına tek satır (Flink ve Python eğitim koşuları aynı şema).
- Hive DDL: `infra/hive/contract.hql`. `training_sets` ve `model_registry` Python'da yazılır (`py/ml_platform.py`).

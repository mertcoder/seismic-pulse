-- Seismic Pulse sözleşme tabloları + bounded Parquet ikizleri (Hive 4).
-- Kaynak: course-assets-v1/contract/contract.hql (live Avro tabloları ve iki Parquet tablosu birebir),
-- üstüne: bounded ikizler (*_bounded) ve experiment_runs'ın ek kolonları. Sözleşme ek kolona izin verir.
-- Dizin düzeni: /seismic/<live|bounded>/<sözleşme tablosu>/<partition>/dt=YYYY-MM-DD/
-- Yeni partition'lar için: infra/hive/repair.hql

-- ---------------------------------------------------------------- live (Avro, zamanlar epoch ms)
CREATE EXTERNAL TABLE IF NOT EXISTS triggers_avro (
  run_id STRING, trigger_id STRING, seed_id STRING, kind STRING,
  trigger_event_ms BIGINT, peak_ratio DOUBLE, emitted_wall_ms BIGINT)
PARTITIONED BY (rule_version STRING, dt STRING)
STORED AS AVRO LOCATION '/seismic/live/triggers_avro/';

CREATE EXTERNAL TABLE IF NOT EXISTS candidates_avro (
  run_id STRING, candidate_id STRING, state STRING, first_trigger_event_ms BIGINT,
  stations ARRAY<STRING>, catalog_event_id STRING, catalog_version INT,
  state_event_ms BIGINT)  -- ek kolon: durum değişikliğinin olay zamanı
PARTITIONED BY (rule_version STRING, dt STRING)
STORED AS AVRO LOCATION '/seismic/live/candidates_avro/';

CREATE EXTERNAL TABLE IF NOT EXISTS station_health_avro (
  run_id STRING, seed_id STRING, minute_event_ms BIGINT, chunks INT, duplicates INT,
  chunks_too_late INT, gap_seconds DOUBLE, mean_delay_ms BIGINT)
PARTITIONED BY (dt STRING)
STORED AS AVRO LOCATION '/seismic/live/station_health_avro/';

CREATE EXTERNAL TABLE IF NOT EXISTS predictions_avro (
  run_id STRING, entity_id STRING, features MAP<STRING,DOUBLE>, prediction DOUBLE, baseline DOUBLE,
  alerted BOOLEAN, is_warmup BOOLEAN, event_ms BIGINT,
  third_chunk_arrival_wall_ms BIGINT, ready_wall_ms BIGINT, emitted_wall_ms BIGINT)
PARTITIONED BY (model_name STRING, model_version STRING, dt STRING)
STORED AS AVRO LOCATION '/seismic/live/predictions_avro/';

-- ---------------------------------------------------------------- bounded (Parquet: aynı kolonlar + TIMESTAMP ikizleri)
CREATE EXTERNAL TABLE IF NOT EXISTS triggers_bounded (
  run_id STRING, trigger_id STRING, seed_id STRING, kind STRING,
  trigger_event_ms BIGINT, peak_ratio DOUBLE, emitted_wall_ms BIGINT,
  trigger_event_ts TIMESTAMP, emitted_wall_ts TIMESTAMP)
PARTITIONED BY (rule_version STRING, dt STRING)
STORED AS PARQUET LOCATION '/seismic/bounded/triggers_avro/';

CREATE EXTERNAL TABLE IF NOT EXISTS candidates_bounded (
  run_id STRING, candidate_id STRING, state STRING, first_trigger_event_ms BIGINT,
  stations ARRAY<STRING>, catalog_event_id STRING, catalog_version INT, state_event_ms BIGINT,
  first_trigger_event_ts TIMESTAMP, state_event_ts TIMESTAMP)
PARTITIONED BY (rule_version STRING, dt STRING)
STORED AS PARQUET LOCATION '/seismic/bounded/candidates_avro/';

CREATE EXTERNAL TABLE IF NOT EXISTS station_health_bounded (
  run_id STRING, seed_id STRING, minute_event_ms BIGINT, chunks INT, duplicates INT,
  chunks_too_late INT, gap_seconds DOUBLE, mean_delay_ms BIGINT,
  minute_event_ts TIMESTAMP)
PARTITIONED BY (dt STRING)
STORED AS PARQUET LOCATION '/seismic/bounded/station_health_avro/';

CREATE EXTERNAL TABLE IF NOT EXISTS predictions_bounded (
  run_id STRING, entity_id STRING, features MAP<STRING,DOUBLE>, prediction DOUBLE, baseline DOUBLE,
  alerted BOOLEAN, is_warmup BOOLEAN, event_ms BIGINT,
  third_chunk_arrival_wall_ms BIGINT, ready_wall_ms BIGINT, emitted_wall_ms BIGINT,
  event_ts TIMESTAMP, third_chunk_arrival_wall_ts TIMESTAMP, ready_wall_ts TIMESTAMP, emitted_wall_ts TIMESTAMP)
PARTITIONED BY (model_name STRING, model_version STRING, dt STRING)
STORED AS PARQUET LOCATION '/seismic/bounded/predictions_avro/';

-- ---------------------------------------------------------------- kendi tablolarımız
-- UC1 too-late yan çıkışı (spec §4 UC1: "send them to a side output"; deney 2)
CREATE EXTERNAL TABLE IF NOT EXISTS late_chunks_avro (
  run_id STRING, seed_id STRING, start_event_ms BIGINT, end_event_ms BIGINT, `partition` INT)
PARTITIONED BY (rule_version STRING, dt STRING)
STORED AS AVRO LOCATION '/seismic/live/late_chunks_avro/';

CREATE EXTERNAL TABLE IF NOT EXISTS late_chunks_bounded (
  run_id STRING, seed_id STRING, start_event_ms BIGINT, end_event_ms BIGINT, `partition` INT,
  start_event_ts TIMESTAMP, end_event_ts TIMESTAMP)
PARTITIONED BY (rule_version STRING, dt STRING)
STORED AS PARQUET LOCATION '/seismic/bounded/late_chunks_avro/';

-- ---------------------------------------------------------------- Parquet sözleşme tabloları
CREATE EXTERNAL TABLE IF NOT EXISTS region_profiles_pq (
  run_id STRING, region_cell STRING, slot_start TIMESTAMP,
  n_1d INT, n_7d INT, n_30d INT, n_m3_30d INT, max_mag_7d DOUBLE,
  hours_since_m3 DOUBLE, rate_ratio_7d DOUBLE, fault_km DOUBLE,
  is_warmup BOOLEAN, feature_version STRING)  -- ek kolonlar
PARTITIONED BY (rule_version STRING, dt STRING)
STORED AS PARQUET LOCATION '/seismic/bounded/region_profiles_pq/';

-- live koşunun bölge profilleri (Avro; spec §7: Avro'da zamanlar epoch ms BIGINT)
CREATE EXTERNAL TABLE IF NOT EXISTS region_profiles_live (
  run_id STRING, region_cell STRING, slot_start BIGINT,
  n_1d INT, n_7d INT, n_30d INT, n_m3_30d INT, max_mag_7d DOUBLE,
  hours_since_m3 DOUBLE, rate_ratio_7d DOUBLE, fault_km DOUBLE,
  is_warmup BOOLEAN, feature_version STRING)
PARTITIONED BY (rule_version STRING, dt STRING)
STORED AS AVRO LOCATION '/seismic/live/region_profiles_pq/';

-- ---------------------------------------------------------------- ortak ML platformu (spec §4.5)
-- Dosyalarda model_name/model_version kolonları da var; Hive'da partition kolonu olarak (dizin adından) okunur.
-- labels: model_name kolonlu etiketler (UC3 0/1, t + 14 g; UC4 katalog büyüklüğü, revizyonda yeni label_version).
CREATE EXTERNAL TABLE IF NOT EXISTS labels_avro (
  run_id STRING, entity_id STRING, event_ms BIGINT, label DOUBLE, label_version INT, label_status STRING,
  decided_event_ms BIGINT, source STRING)
PARTITIONED BY (model_name STRING, dt STRING)
STORED AS AVRO LOCATION '/seismic/live/labels_avro/';

CREATE EXTERNAL TABLE IF NOT EXISTS labels_bounded (
  run_id STRING, entity_id STRING, event_ms BIGINT, label DOUBLE, label_version INT, label_status STRING,
  decided_event_ms BIGINT, source STRING, event_ts TIMESTAMP, decided_event_ts TIMESTAMP)
PARTITIONED BY (model_name STRING, dt STRING)
STORED AS PARQUET LOCATION '/seismic/bounded/labels_avro/';

-- evaluation: ortak gecikmeli etiket join'i; her (tahmin, etiket sürümü) çifti bir satır
CREATE EXTERNAL TABLE IF NOT EXISTS evaluation_avro (
  run_id STRING, entity_id STRING, event_ms BIGINT, prediction DOUBLE, baseline DOUBLE, label DOUBLE, label_version INT,
  error DOUBLE, abs_err DOUBLE, sq_err DOUBLE, sq_err_baseline DOUBLE, is_warmup BOOLEAN)
PARTITIONED BY (model_name STRING, model_version STRING, dt STRING)
STORED AS AVRO LOCATION '/seismic/live/evaluation_avro/';

CREATE EXTERNAL TABLE IF NOT EXISTS evaluation_bounded (
  run_id STRING, entity_id STRING, event_ms BIGINT, prediction DOUBLE, baseline DOUBLE, label DOUBLE, label_version INT,
  error DOUBLE, abs_err DOUBLE, sq_err DOUBLE, sq_err_baseline DOUBLE, is_warmup BOOLEAN, event_ts TIMESTAMP)
PARTITIONED BY (model_name STRING, model_version STRING, dt STRING)
STORED AS PARQUET LOCATION '/seismic/bounded/evaluation_avro/';

-- training_sets / model_registry: Python eğitim koşuları yazar (py/ml_platform.py), HDFS'e scripts/publish_ml.sh koyar.
-- run_id = eğitim koşusu (experiment_runs'ta run_kind = train), source_run_id = özellikleri üreten bounded koşu.
CREATE EXTERNAL TABLE IF NOT EXISTS training_sets (
  run_id STRING, entity_id STRING, event_ms BIGINT, features MAP<STRING,DOUBLE>, label DOUBLE, split STRING,
  source_run_id STRING)
PARTITIONED BY (model_name STRING, model_version STRING)
STORED AS PARQUET LOCATION '/seismic/bounded/training_sets/';

CREATE EXTERNAL TABLE IF NOT EXISTS model_registry (
  run_id STRING, model_name STRING, model_version STRING, type STRING, feature_version STRING, features STRING,
  coefficients STRING, model_sha256 STRING, source_run_id STRING, training_rows BIGINT, metrics STRING, code_commit STRING,
  created_at STRING)
STORED AS PARQUET LOCATION '/seismic/bounded/model_registry/';

-- UC4: PRELIMINARY başına ilk 3 istasyonun P özellikleri (COMPLETE | INCOMPLETE | INVALID)
CREATE EXTERNAL TABLE IF NOT EXISTS uc4_features_avro (
  run_id STRING, candidate_id STRING, event_ms BIGINT, status STRING, seeds ARRAY<STRING>, trigger_ms ARRAY<BIGINT>,
  pd ARRAY<DOUBLE>, tauc ARRAY<DOUBLE>, mean_log_pd DOUBLE, mean_tauc DOUBLE, mean_log_dist DOUBLE)
PARTITIONED BY (rule_version STRING, dt STRING)
STORED AS AVRO LOCATION '/seismic/live/uc4_features_avro/';

CREATE EXTERNAL TABLE IF NOT EXISTS uc4_features_bounded (
  run_id STRING, candidate_id STRING, event_ms BIGINT, status STRING, seeds ARRAY<STRING>, trigger_ms ARRAY<BIGINT>,
  pd ARRAY<DOUBLE>, tauc ARRAY<DOUBLE>, mean_log_pd DOUBLE, mean_tauc DOUBLE, mean_log_dist DOUBLE, event_ts TIMESTAMP)
PARTITIONED BY (rule_version STRING, dt STRING)
STORED AS PARQUET LOCATION '/seismic/bounded/uc4_features_avro/';

-- ---------------------------------------------------------------- Parquet sözleşme tabloları
CREATE EXTERNAL TABLE IF NOT EXISTS region_profiles_pq (
  run_id STRING, region_cell STRING, slot_start TIMESTAMP,
  n_1d INT, n_7d INT, n_30d INT, n_m3_30d INT, max_mag_7d DOUBLE,
  hours_since_m3 DOUBLE, rate_ratio_7d DOUBLE, fault_km DOUBLE,
  is_warmup BOOLEAN, feature_version STRING)  -- ek kolonlar
PARTITIONED BY (rule_version STRING, dt STRING)
STORED AS PARQUET LOCATION '/seismic/bounded/region_profiles_pq/';

-- live koşunun bölge profilleri (Avro; spec §7: Avro'da zamanlar epoch ms BIGINT)
CREATE EXTERNAL TABLE IF NOT EXISTS region_profiles_live (
  run_id STRING, region_cell STRING, slot_start BIGINT,
  n_1d INT, n_7d INT, n_30d INT, n_m3_30d INT, max_mag_7d DOUBLE,
  hours_since_m3 DOUBLE, rate_ratio_7d DOUBLE, fault_km DOUBLE,
  is_warmup BOOLEAN, feature_version STRING)
PARTITIONED BY (rule_version STRING, dt STRING)
STORED AS AVRO LOCATION '/seismic/live/region_profiles_pq/';

-- ---------------------------------------------------------------- ortak ML platformu (spec §4.5)
-- Dosyalarda model_name/model_version kolonları da var; Hive'da partition kolonu olarak (dizin adından) okunur.
CREATE EXTERNAL TABLE IF NOT EXISTS labels_avro (
  run_id STRING, entity_id STRING, event_ms BIGINT, label INT, label_status STRING,
  label_cutoff_ms BIGINT, decided_event_ms BIGINT)
PARTITIONED BY (model_name STRING, dt STRING)
STORED AS AVRO LOCATION '/seismic/live/labels_avro/';

CREATE EXTERNAL TABLE IF NOT EXISTS labels_bounded (
  run_id STRING, entity_id STRING, event_ms BIGINT, label INT, label_status STRING,
  label_cutoff_ms BIGINT, decided_event_ms BIGINT, event_ts TIMESTAMP, decided_event_ts TIMESTAMP)
PARTITIONED BY (model_name STRING, dt STRING)
STORED AS PARQUET LOCATION '/seismic/bounded/labels_avro/';

CREATE EXTERNAL TABLE IF NOT EXISTS evaluation_avro (
  run_id STRING, entity_id STRING, event_ms BIGINT,
  prediction DOUBLE, baseline DOUBLE, label INT, sq_err DOUBLE, sq_err_baseline DOUBLE, is_warmup BOOLEAN)
PARTITIONED BY (model_name STRING, model_version STRING, dt STRING)
STORED AS AVRO LOCATION '/seismic/live/evaluation_avro/';

CREATE EXTERNAL TABLE IF NOT EXISTS evaluation_bounded (
  run_id STRING, entity_id STRING, event_ms BIGINT,
  prediction DOUBLE, baseline DOUBLE, label INT, sq_err DOUBLE, sq_err_baseline DOUBLE, is_warmup BOOLEAN,
  event_ts TIMESTAMP)
PARTITIONED BY (model_name STRING, model_version STRING, dt STRING)
STORED AS PARQUET LOCATION '/seismic/bounded/evaluation_avro/';

CREATE EXTERNAL TABLE IF NOT EXISTS experiment_runs (
  run_id STRING, track STRING, run_kind STRING, assets_version STRING, code_commit STRING,
  rule_version STRING, feature_version STRING, model_versions STRING, source_offsets STRING,
  replay_speed STRING, replay_offset_ms BIGINT, reorder_lateness_ms BIGINT,
  start_time TIMESTAMP, end_time TIMESTAMP,
  ucs STRING, rules_sha256 STRING, models_sha256 STRING, args STRING)
STORED AS PARQUET LOCATION '/seismic/bounded/experiment_runs/';

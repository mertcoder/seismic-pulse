#!/usr/bin/env bash
# Python eğitim koşularının yazdığı ortak ML tablolarını (export/ml/{training_sets,model_registry,experiment_runs})
# HDFS'e koyar: /seismic/bounded/training_sets/model_name=…/model_version=…/, /seismic/bounded/model_registry/ ve
# eğitim koşularının satırları /seismic/bounded/experiment_runs/ (Flink koşularıyla aynı tablo).
set -e
ROOT="$(cd "$(dirname "$0")/.." && pwd)"
for t in training_sets model_registry experiment_runs; do
  [[ -d "$ROOT/export/ml/$t" ]] || continue
  tmp="/tmp/publish-$(date +%s%N)"
  docker cp "$ROOT/export/ml/$t" "seismic-namenode-1:$tmp"
  docker exec seismic-namenode-1 bash -c "hdfs dfs -mkdir -p /seismic/bounded/$t && hdfs dfs -cp -f -p file://$tmp/* /seismic/bounded/$t/ 2>/dev/null || hdfs dfs -put -f $tmp/* /seismic/bounded/$t/"
done
"$ROOT/scripts/hive.sh" -e "MSCK REPAIR TABLE training_sets;" >/dev/null
echo "yayınlandı: training_sets, model_registry, experiment_runs (eğitim koşuları)"

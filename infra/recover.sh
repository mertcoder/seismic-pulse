#!/usr/bin/env bash
# Docker daemon (ya da makine) yeniden başladıktan sonra kümeyi toparlar.
# Gözlenen (4 Ara): namenode metadata'sını kaybedip yeniden formatlanıyor → datanode "Incompatible clusterIDs"
# ile kayıt olamıyor ("0 datanode(s) running", checkpoint'ler düşer); HiveServer2 eski PID dosyası yüzünden açılmıyor.
# Kursun compose'unda HDFS ve metastore için volume yok: HDFS içeriği ve Hive tabloları SİLİNİR.
# Kafka verisi (kafka-data volume) korunur. Sonra: Hive DDL'i yeniden kur.
set -e
ROOT="$(cd "$(dirname "$0")/.." && pwd)"
"$ROOT/infra/compose.sh" up -d --force-recreate namenode datanode metastore hiveserver2 jobmanager taskmanager
for i in $(seq 1 60); do
  docker exec seismic-namenode-1 hdfs dfsadmin -report 2>/dev/null | grep -q 'Live datanodes (1)' && break; sleep 3
done
docker exec seismic-namenode-1 bash -c 'hdfs dfs -mkdir -p /flink/checkpoints /seismic && hdfs dfs -chmod -R 777 /flink /seismic'
for i in $(seq 1 60); do
  docker exec seismic-hiveserver2-1 beeline -u jdbc:hive2://localhost:10000 -e 'select 1' >/dev/null 2>&1 && break; sleep 5
done
"$ROOT/scripts/hive.sh" -f infra/hive/contract.hql >/dev/null
"$ROOT/infra/topics.sh" >/dev/null
echo "küme hazır: HDFS boş, Hive sözleşme tabloları kuruldu, Kafka topic'leri korundu"

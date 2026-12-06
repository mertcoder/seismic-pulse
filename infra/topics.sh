#!/usr/bin/env bash
# Kafka topic'leri (spec §3.1, §3.3). Tekrar çalıştırmak güvenli (--if-not-exists); var olan topic'e dokunmaz.
#   Kaynak (sabit, replay set; proje boyunca silinmez): seis.waveform.chunks (12), seis.catalog.feed (1)
#   Eğitim kaynağı: seis.training.chunks (12; py/training_producer.py)
#   Türetilmiş (live koşu yazar, common/TopicSink): seis.triggers (12), seis.candidates (1), seis.predictions (1)
# Hepsi retention.ms=-1 (broker varsayılanı da -1; kursun compose'u). Kursun producer'ları kaynak topic'leri
# aynı ayarlarla kendileri de oluşturur.
set -e
create() {
  docker exec seismic-kafka-1 /opt/kafka/bin/kafka-topics.sh --bootstrap-server kafka:19092 --create --if-not-exists \
    --topic "$1" --partitions "$2" --replication-factor 1 --config retention.ms=-1 --config max.message.bytes=2097152 \
    2>&1 | grep -vE '^WARNING|^$' || true
}
create seis.waveform.chunks 12
create seis.catalog.feed 1
create seis.training.chunks 12
create seis.triggers 12
create seis.candidates 1
create seis.predictions 1
docker exec seismic-kafka-1 /opt/kafka/bin/kafka-topics.sh --bootstrap-server kafka:19092 --list

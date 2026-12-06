#!/usr/bin/env bash
# Gerçek hızlı (--speed 1) pencere (spec §2.3, §4 UC4 lead time; deney 5 gecikmeleri): dalga formu ve katalog aynı
# --wall-zero ile, kendi topic'lerinde (seis.waveform.<ad>, seis.catalog.<ad>; py/produce.py), live job UC1+UC2+UC4.
#   scripts/latency_window.sh AD START END STATIONS [job argümanları]
#   örn. scripts/latency_window.sh rt-m71 2019-07-06T02:45:00Z 2019-07-06T03:45:00Z all --lateness-ms 1000 \
#        --model-versions eew_magnitude=v1
# Sıra (spec §3.2): katalog 2019-06-04'ten START'a kadar hızlı, sonra adımlı; dalga formu producer'ı replay_offset_ms'i
# loglar; live job (run_id = AD-live) bu satırı experiment_runs'a yazar; producer'lar bitince son checkpoint beklenir,
# job iptal edilir. Sonra: scripts/score.sh AD-live --uc 1,2,4 --start START --end END
set -e
ROOT="$(cd "$(dirname "$0")/.." && pwd)"
NAME=$1; START=$2; END=$3; STATIONS=$4; shift 4 || { echo "kullanım: $0 AD START END STATIONS [job argümanları]"; exit 2; }
WT="seis.waveform.$NAME"; CT="seis.catalog.$NAME"; LOG="$ROOT/replay_log.jsonl"
PY="$ROOT/.venv/bin/python"; [[ -x "$PY" ]] || PY=python3
K() { docker exec seismic-kafka-1 /opt/kafka/bin/kafka-topics.sh --bootstrap-server kafka:19092 "$@" 2>&1 | grep -v '^WARNING' || true; }
if K --list | grep -qxE "$WT|$CT"; then echo "topic zaten var ($WT / $CT): yeni bir AD verin"; exit 1; fi
K --create --topic "$WT" --partitions 12 --replication-factor 1 --config retention.ms=-1 --config max.message.bytes=2097152
K --create --topic "$CT" --partitions 1 --replication-factor 1 --config retention.ms=-1
W=$(( $(date +%s%3N) + ${LEAD_S:-90} * 1000 ))
OUT="$ROOT/results/latency-$NAME"; mkdir -p "$OUT"
"$PY" "$ROOT/py/produce.py" catalog --topic "$CT" --start 2019-06-04T00:00:00Z --end "$END" --align-at "$START" \
  --pace-until "$END" --speed 1 --wall-zero "$W" --log "$LOG" > "$OUT/catalog_producer.log" 2>&1 &
CP=$!
"$PY" "$ROOT/py/produce.py" waveform --topic "$WT" --stations "$STATIONS" --start "$START" --end "$END" --speed 1 \
  --wall-zero "$W" --log "$LOG" > "$OUT/waveform_producer.log" 2>&1 &
WP=$!
for i in $(seq 1 120); do grep -q "\"topic\": \"$WT\"" "$LOG" 2>/dev/null && break; sleep 1; done
# katalog topic'inde ilk kayıtlar olmalı: live job başlangıç offset'ini zaman damgasından (2019-06-04) çözer
for i in $(seq 1 60); do
  N=$(docker exec seismic-kafka-1 /opt/kafka/bin/kafka-get-offsets.sh --bootstrap-server kafka:19092 --topic "$CT" 2>/dev/null \
      | awk -F: '{s+=$3} END {print s+0}')
  [[ "$N" -gt 1000 ]] && break; sleep 1
done
grep -q "\"topic\": \"$WT\"" "$LOG" || { echo "waveform producer başlamadı"; kill $CP $WP; exit 1; }
"$ROOT/infra/run-job.sh" live "$NAME-live" --uc 1,2,4 --chunks-topic "$WT" --catalog-topic "$CT" "$@" 2>&1 \
  | grep -E "JobID|Caused|Exception" | tee "$OUT/job.txt"
JOB=$(grep -oE '[0-9a-f]{32}' "$OUT/job.txt" | head -1)
echo "wall_zero=$W job=$JOB; producer'lar bekleniyor (gerçek zaman)"
wait $WP; wait $CP || true
T0=$(date +%s%3N)
for i in $(seq 1 60); do  # son veriden sonra bir checkpoint daha (dosyalar kapanır, sayılar kesinleşir)
  L=$(docker exec seismic-jobmanager-1 curl -s "localhost:8081/jobs/$JOB/checkpoints" \
      | python3 -c "import sys,json;l=json.load(sys.stdin)['latest']['completed'];print(l['latest_ack_timestamp'] if l else 0)")
  [[ "$L" -gt $(( T0 + 20000 )) ]] && break; sleep 5
done
docker exec seismic-jobmanager-1 flink cancel "$JOB" >/dev/null 2>&1 || true
echo "bitti: $NAME-live (topic'ler $WT, $CT)"

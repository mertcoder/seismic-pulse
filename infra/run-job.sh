#!/usr/bin/env bash
# Seismic Pulse job'ını provenance bilgisiyle gönderir (Launcher, spec §5 deney 6).
#   infra/run-job.sh live    RUN_ID [--uc 1,2 --lateness-ms 1000 ...]   (detached; experiment_runs hemen yazılır)
#   infra/run-job.sh bounded RUN_ID [--start ISO --end ISO ...]        (attached; satır başta, end_time bitişte)
#   SAVEPOINT=<chk yolu> infra/run-job.sh live RUN_ID ... --resume       (aynı run_id ile checkpoint'ten devam)
# Ekler: --code-commit (git HEAD, değişiklik varsa -dirty), --replay-speed/--replay-offset-ms (replay_log.jsonl'de
# koşunun kaynağını basan producer'ın son satırı; REPLAY_LOG ile değiştirilebilir, argümanla verilirse dokunulmaz).
set -e
ROOT="$(cd "$(dirname "$0")/.." && pwd)"
MODE=$1; RUN_ID=$2; shift 2 || { echo "kullanım: $0 live|bounded RUN_ID [argümanlar]"; exit 2; }
COMMIT=$(git -C "$ROOT" rev-parse --short=12 HEAD)
# jar'a giren her şey: kod, kurallar, modeller, statik özellik dosyaları (takip edilmeyen dosyalar dahil)
[[ -z "$(git -C "$ROOT" status --porcelain -- flink-job/src flink-job/pom.xml rules models features)" ]] || COMMIT="$COMMIT-dirty"
REPLAY_LOG=${REPLAY_LOG:-$ROOT/replay_log.jsonl}
extra=()
if [[ -f "$REPLAY_LOG" && " $* " != *" --replay-speed "* ]]; then
  # Koşunun okuduğu kaynağı basan producer'ın son satırı: --chunks-topic (varsayılan seis.waveform.chunks);
  # UC1'siz koşularda (--uc 3) katalog producer'ı. Eğitim producer'ı hızsız basar: speed max, offset yok.
  read -r SPEED OFFSET < <(python3 - "$REPLAY_LOG" "$@" <<'PY'
import json, sys
args = sys.argv[2:]
opt = lambda k, d: args[args.index(k) + 1] if k in args and args.index(k) + 1 < len(args) else d
topic, ucs = opt("--chunks-topic", "seis.waveform.chunks"), opt("--uc", "")
want = "catalog" if ucs and "1" not in ucs.split(",") else topic
def src(r):
    if r.get("producer") == "waveform": return "seis.waveform.chunks"
    if r.get("producer") == "catalog": return "catalog"
    return r.get("topic")
rows = [json.loads(l) for l in open(sys.argv[1]) if l.strip()]
w = [r for r in rows if src(r) == want and not r.get("done")]
if not w: print("", "")
elif "replay_offset_ms" in w[-1]: print(w[-1]["speed"], w[-1]["replay_offset_ms"])
else: print("max", "")
PY
)
  if [[ -n "$SPEED" ]]; then extra+=(--replay-speed "$SPEED"); fi
  if [[ -n "$OFFSET" ]]; then extra+=(--replay-offset-ms "$OFFSET"); fi
fi
detach=(); [[ "$MODE" == live ]] && detach=(-d)
# Checkpoint/savepoint'ten devam (deney 4): SAVEPOINT=hdfs://namenode:8020/flink/checkpoints/<job>/chk-N ... --resume
[[ -n "$SAVEPOINT" ]] && detach+=(-s "$SAVEPOINT")
exec "$ROOT/infra/flink-run.sh" "${detach[@]}" -c edu.hpdp.seismicpulse.Launcher \
  --mode "$MODE" --run-id "$RUN_ID" --code-commit "$COMMIT" "${extra[@]}" "$@"

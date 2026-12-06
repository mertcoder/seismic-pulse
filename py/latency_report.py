"""UC4 gecikme ayrıştırması (spec §4 UC4 kabul: gecikme p50/p95, gecikme bütçesi) — bir --speed 1 live koşusu için.

predictions_avro (eew_magnitude) + uc4_features_avro + experiment_runs (replay_offset_ms) okunur. Tahmin başına:
  scoring     = emitted − ready                    (spec: scoring latency)
  end_to_end  = emitted − third_chunk_arrival      (spec: end-to-end latency)
  alert_event = emitted − replay_offset            (alarmın 2019 zaman çizgisindeki yeri)
  after_3rd   = alert_event − 3. trigger           (3 s pencere + chunk + L + watermark + UC2 payı + işlem)
  window_end  = ready − replay_offset − (3. trigger + 3 s)   (pencere tamamlandıktan sonra özelliklerin hazır olması)
İsteğe bağlı: türetilmiş topic'lerdeki mesaj sayıları HDFS satırlarıyla (S1).

    python py/latency_report.py EXPORT --run-id rt-smoke-dev-live [--topics seis.triggers=N,...] --out results/...
"""
import argparse
import glob
import json
import os


def avro_rows(export, mode, table, run_id):
    from fastavro import reader
    rows = []
    for f in glob.glob(os.path.join(export, mode, table, "**", "*.avro"), recursive=True):
        if os.path.basename(f).startswith("."):
            continue
        parts = dict(s.split("=", 1) for s in f.split(os.sep) if "=" in s)
        with open(f, "rb") as fh:
            rows += [dict(r, **{"__" + k: v for k, v in parts.items()}) for r in reader(fh) if r["run_id"] == run_id]
    return rows


def pct(xs, q):
    xs = sorted(xs)
    if not xs:
        return None
    k = (len(xs) - 1) * q
    lo, hi = int(k), min(int(k) + 1, len(xs) - 1)
    return xs[lo] + (xs[hi] - xs[lo]) * (k - lo)


def summary(xs):
    return {"n": len(xs), "p50": pct(xs, 0.5), "p95": pct(xs, 0.95), "min": min(xs) if xs else None,
            "max": max(xs) if xs else None}


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("export")
    ap.add_argument("--run-id", required=True)
    ap.add_argument("--topics", default="", help="topic=mesaj_sayısı,... (S1 karşılaştırması)")
    ap.add_argument("--out", required=True)
    a = ap.parse_args()
    import pyarrow.parquet as pq
    run = pq.read_table(os.path.join(a.export, "bounded", "experiment_runs", f"{a.run_id}.parquet")).to_pylist()[0]
    off = run["replay_offset_ms"]
    preds = [r for r in avro_rows(a.export, "live", "predictions_avro", a.run_id) if r.get("__model_name") == "eew_magnitude"]
    feats = {r["candidate_id"]: r for r in avro_rows(a.export, "live", "uc4_features_avro", a.run_id)}
    rows = []
    for p in preds:
        f = feats.get(p["entity_id"])
        if not f or not p.get("ready_wall_ms"):
            continue
        third = sorted(f["trigger_ms"])[-1]
        alert_event = p["emitted_wall_ms"] - off
        rows.append({"entity_id": p["entity_id"], "first_trigger_ms": f["event_ms"], "third_trigger_ms": third,
                     "prediction": p["prediction"], "alerted": p["alerted"],
                     "scoring_ms": p["emitted_wall_ms"] - p["ready_wall_ms"],
                     "end_to_end_ms": p["emitted_wall_ms"] - p["third_chunk_arrival_wall_ms"],
                     "alert_after_first_trigger_ms": alert_event - f["event_ms"],
                     "alert_after_third_trigger_ms": alert_event - third,
                     "ready_after_window_end_ms": p["ready_wall_ms"] - off - (third + 3000)})
    out = {"run_id": a.run_id, "replay_speed": run["replay_speed"], "replay_offset_ms": off,
           "reorder_lateness_ms": run["reorder_lateness_ms"], "predictions": len(rows),
           "alerts": sum(r["alerted"] for r in rows)}
    for k in ("scoring_ms", "end_to_end_ms", "ready_after_window_end_ms", "alert_after_third_trigger_ms",
              "alert_after_first_trigger_ms"):
        out[k] = summary([r[k] for r in rows])
    if a.topics:
        hdfs = {"seis.triggers": len(avro_rows(a.export, "live", "triggers_avro", a.run_id)),
                "seis.candidates": len(avro_rows(a.export, "live", "candidates_avro", a.run_id)),
                "seis.predictions": len(avro_rows(a.export, "live", "predictions_avro", a.run_id))}
        out["topics_vs_hdfs"] = {t: {"topic": int(n), "hdfs": hdfs.get(t)}
                                 for t, n in (x.split("=") for x in a.topics.split(","))}
    out["rows"] = sorted(rows, key=lambda r: r["first_trigger_ms"])
    os.makedirs(a.out, exist_ok=True)
    json.dump(out, open(os.path.join(a.out, "latency.json"), "w"), indent=1)
    print(json.dumps({k: v for k, v in out.items() if k != "rows"}, indent=1))


if __name__ == "__main__":
    main()

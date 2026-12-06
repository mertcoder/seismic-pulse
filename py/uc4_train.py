"""UC4 eew_magnitude eğitimi (spec §4 UC4, §4.5; Python, Track C).

Girdi: training window'larının aynı UC1 + UC2 + UC4 koduyla bounded koşusu (`--uc 1,2,4 --chunks-topic
seis.training.chunks --catalog-topic none`) → uc4_features_avro (bounded Parquet), ve kursun training_windows/index.csv'si.

Aday başına bir eğitim satırı: PRELIMINARY'nin ilk 3 istasyonunun P özellikleri (COMPLETE), etiket = olayın katalog
büyüklüğü (index.csv). Olay: ilk trigger'dan 0–30 s önceki training olayı. Pick'ler yalnız P dalgasını doğrular:
ilk 3 istasyonun her trigger'ı o istasyonun resmi P pick'ine ±1 s. Olay başına en erken doğrulanmış aday.
Dışlananlar büyüklük ve istasyona göre raporlanır. Bölme: eğitim 2010–2017, doğrulama 2018 (origin yılı).
Model: M̂ = a + b·mean(log10 Pd) + c·mean(τc) + d·mean_log_dist (en küçük kareler) → models/eew_magnitude/<sürüm>.json.

Eğitim kendisi bir koşudur (spec §5 deney 6): --run-id ile experiment_runs satırı (run_kind = train), training_sets ve
model_registry satırları bu run_id'yi taşır; --features-run özellikleri üreten bounded koşudur. Sürüm zaten varsa JSON'a
dokunulmaz, aynı modelin çıktığı doğrulanır (ml_platform.save_or_verify).

    python py/uc4_train.py EXPORT --features-run uc4-train-features-3 --run-id uc4-train-v1-1 --version v1 \
        --report results/.../uc4_train_report.json
"""
import argparse
import collections
import csv
import glob
import json
import os
import sys
import time
from datetime import datetime, timezone

import numpy as np
import pyarrow as pa
import pyarrow.parquet as pq

HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, HERE)
import ml_platform  # noqa: E402

ASSETS = os.path.join(HERE, "..", "course-assets-v1", "course-assets-v1", "data")
FEATURES = ["mean_log_pd", "mean_tauc", "mean_log_dist"]


def year(ms):
    return datetime.fromtimestamp(ms / 1000, tz=timezone.utc).year


def mag_bin(m):
    return f"M{int(m * 2) / 2:.1f}"


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("export")
    ap.add_argument("--features-run", required=True, help="uc4_features_avro'yu üreten bounded koşu")
    ap.add_argument("--run-id", required=True, help="bu eğitim koşusunun run_id'si (benzersiz)")
    ap.add_argument("--version", required=True)
    ap.add_argument("--report")
    a = ap.parse_args()
    out_root = os.path.join(HERE, "..", "export", "ml")
    ml_platform.ensure_new_run(a.run_id, out_root, a.export)
    t_start = int(time.time() * 1000)

    idx = [r for r in csv.DictReader(open(os.path.join(ASSETS, "training_windows", "index.csv"))) if r["status"] == "ok"]
    events = {}
    picks = {}
    for r in idx:
        events[r["event_id"]] = {"origin": int(r["origin_ms"]), "mag": float(r["magnitude"])}
        picks[(r["event_id"], r["seed_id"])] = int(r["pick_ms"])
    by_origin = sorted((e["origin"], k) for k, e in events.items())
    origins = [o for o, _ in by_origin]

    files = glob.glob(os.path.join(a.export, "bounded", "uc4_features_avro", "**", "*.parquet"), recursive=True)
    t = pa.concat_tables([pq.read_table(f) for f in files if not os.path.basename(f).startswith(".")])
    rows = [r for r in t.to_pylist() if r["run_id"] == a.features_run]
    status = collections.Counter(r["status"] for r in rows)

    import bisect
    excl = collections.Counter()
    excl_by_station = collections.Counter()
    ev_reasons = collections.defaultdict(set)  # olay → adaylarının dışlanma nedenleri
    best = {}
    for r in sorted(rows, key=lambda r: r["event_ms"]):
        t0 = r["event_ms"]
        i = bisect.bisect_right(origins, t0) - 1
        cand = [k for o, k in by_origin[max(0, i - 3):i + 1] if 0 <= t0 - o <= 30_000]
        if not cand:
            excl["no_event_within_30s"] += 1
            continue
        ev = max(cand, key=lambda k: events[k]["origin"])  # en yakın önceki olay
        if r["status"] != "COMPLETE":
            excl[f"status_{r['status']}"] += 1
            ev_reasons[ev].add(f"status_{r['status']}")
            continue
        ok = True
        for seed, tm in zip(r["seeds"], r["trigger_ms"]):
            p = picks.get((ev, seed))
            if p is None or abs(tm - p) > 1000:
                ok = False
                excl_by_station[seed] += 1
        if not ok:
            excl["p_not_confirmed_1s"] += 1
            ev_reasons[ev].add("p_not_confirmed_1s")
            continue
        if ev in best:
            excl["later_candidate_same_event"] += 1
            continue
        best[ev] = r

    train_rows = []
    for ev, r in best.items():
        e = events[ev]
        y = year(e["origin"])
        split = "train" if y <= 2017 else "val_2018" if y == 2018 else "other"
        train_rows.append({"entity_id": r["candidate_id"], "event_ms": r["event_ms"],
                           "features": {f: r[f] for f in FEATURES}, "label": e["mag"], "split": split,
                           "event_id": ev})
    covered = set(best)
    missed = collections.Counter(mag_bin(e["mag"]) for k, e in events.items() if k not in covered)
    total = collections.Counter(mag_bin(e["mag"]) for e in events.values())
    # Dışlanan olaylar (spec UC4: "report excluded events by magnitude and station"): olay başına tek neden
    # (adayı yok > P doğrulanmadı > eksik pencere), büyüklüğe göre; istasyona göre: dışlanan olayların pencereleri.
    def reason(k):
        rs = ev_reasons.get(k, set())
        return "no_candidate" if not rs else "p_not_confirmed_1s" if "p_not_confirmed_1s" in rs else sorted(rs)[0]
    excluded = {k: reason(k) for k in events if k not in covered}
    by_mag = collections.defaultdict(collections.Counter)
    for k, why in excluded.items():
        by_mag[mag_bin(events[k]["mag"])][why] += 1
    win_station = collections.Counter(r["seed_id"] for r in idx)
    excl_station = collections.Counter(r["seed_id"] for r in idx if r["event_id"] in excluded)
    excluded_list = sorted(({"event_id": k, "magnitude": events[k]["mag"], "origin_utc":
                             datetime.fromtimestamp(events[k]["origin"] / 1000, tz=timezone.utc).isoformat(),
                             "reason": why, "stations": sorted(r["seed_id"] for r in idx if r["event_id"] == k)}
                            for k, why in excluded.items()), key=lambda x: -x["magnitude"])

    X = {s: np.array([[1.0] + [r["features"][f] for f in FEATURES] for r in train_rows if r["split"] == s]) for s in ("train", "val_2018")}
    Y = {s: np.array([r["label"] for r in train_rows if r["split"] == s]) for s in ("train", "val_2018")}
    beta, *_ = np.linalg.lstsq(X["train"], Y["train"], rcond=None)
    model = {"model_name": "eew_magnitude", "model_version": a.version, "type": "linear", "feature_version": "uc4-f1",
             "features": FEATURES, "coefficients": {"intercept": float(beta[0]), **{f: float(b) for f, b in zip(FEATURES, beta[1:])}}}
    metrics = {}
    for s in ("train", "val_2018"):
        pred = np.array([ml_platform.score(model, dict(zip(FEATURES, x[1:]))) for x in X[s]])
        err = pred - Y[s]
        big = Y[s] >= 4.0
        metrics[s] = {"n": int(len(Y[s])), "mae": float(np.mean(np.abs(err))), "bias": float(np.mean(err)),
                      "mae_m_ge_4": float(np.mean(np.abs(err[big]))) if big.any() else None,
                      "bias_m_ge_4": float(np.mean(err[big])) if big.any() else None, "n_m_ge_4": int(big.sum())}
    path, diff = ml_platform.save_or_verify(model, {"training": {"run_id": a.run_id, "features_run": a.features_run,
                                                                 "train": "2010-2017", "validate": "2018",
                                                                 "rows": len(train_rows)}})
    for r in train_rows:
        r["source_run_id"] = a.features_run
    ml_platform.write_training_set("eew_magnitude", a.version, train_rows, out_root, a.run_id)
    ml_platform.register(path, a.run_id, a.features_run, len(train_rows), metrics, out_root)
    ml_platform.write_run(out_root, a.export, a.run_id, "4", a.features_run, path, t_start, int(time.time() * 1000),
                          sys.argv[1:])

    report = {"run_id": a.run_id, "features_run": a.features_run, "model": f"eew_magnitude/{a.version}",
              "model_file": "verified_existing" if diff is not None else "new", "max_coefficient_diff": diff,
              "coefficients": model["coefficients"],
              "uc4_feature_rows": len(rows), "status": dict(status), "events": len(events),
              "training_rows": len(train_rows), "excluded": dict(excl),
              "p_mismatch_by_station": dict(excl_by_station.most_common()),
              "events_without_training_row_by_magnitude": {k: f"{missed[k]}/{total[k]}" for k in sorted(total)},
              "excluded_events_by_magnitude_and_reason": {k: dict(by_mag[k]) for k in sorted(by_mag)},
              "excluded_events_windows_by_station": {s_: f"{excl_station[s_]}/{win_station[s_]}"
                                                     for s_, _ in excl_station.most_common()},
              "excluded_events": excluded_list,
              "metrics": metrics}
    text = json.dumps(report, indent=1)
    if a.report:
        os.makedirs(os.path.dirname(a.report), exist_ok=True)
        open(a.report, "w").write(text)
    print(text)


if __name__ == "__main__":
    main()

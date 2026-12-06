"""UC3 forecast_m3_7d eğitimi (spec §4 UC3, §4.5; Python, Track C).

Girdi: bounded özellik koşusunun region_profiles_pq'su (HDFS'ten indirilmiş, point-in-time özellikler; aynı Java kodu
live'da da çalışır) + kursun catalog_feed.csv'si (etiketler).

Etiket(hücre, t) = 1 ⇔ hücrede origin ∈ (t, t + 7 g] olan M ≥ 3 olay var. Karar t + 14 g'de verilir; sürümler en geç
7 gün sonra kesinleştiği için bu, son katalogla aynıdır (scorer da son katalogu kullanır). Olgun: t + 14 g ≤ feed sonu.
Bölme zamana göre (spec §2.3, §9): eğitim 2000–2017 (is_warmup hariç), doğrulama 2018, test 2019.

Model: ham 8 özellik üzerinde lojistik regresyon; standartlaştırma katsayılara katlanır, böylece Java ve Python aynı
ham özellik vektörünü aynı formülle skorlar (ml_platform.score). Çıktı: models/forecast_m3_7d/<sürüm>.json + rapor.

Eğitim kendisi bir koşudur (spec §5 deney 6): --run-id ile experiment_runs satırı (run_kind = train); training_sets
(eğitim/doğrulama/test satırları, olgun etiketli, is_warmup hariç) ve model_registry bu run_id'yi taşır. Sürüm zaten
varsa JSON'a dokunulmaz, aynı modelin çıktığı doğrulanır (ml_platform.save_or_verify).

    python py/uc3_train.py EXPORT_DIR --features-run uc3-features-2 --run-id uc3-train-v1-1 --version v1 \
        [--report results/.../train_report.json]
"""
import argparse
import bisect
import csv
import glob
import json
import os
import sys
import time
from datetime import datetime, timezone

import numpy as np
import pyarrow.parquet as pq
from sklearn.linear_model import LogisticRegression

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import ml_platform  # noqa: E402
from uc3_static import cell_id, ms  # noqa: E402

FEATURES = ["n_1d", "n_7d", "n_30d", "n_m3_30d", "max_mag_7d", "hours_since_m3", "rate_ratio_7d", "fault_km"]
DAY = 86_400_000
FEED_END = ms("2020-01-15T00:00:00Z")
SPLITS = {"train": (ms("2000-01-01T00:00:00Z"), ms("2018-01-01T00:00:00Z")),
          "val_2018": (ms("2018-01-01T00:00:00Z"), ms("2019-01-01T00:00:00Z")),
          "test_2019": (ms("2019-01-01T00:00:00Z"), ms("2020-01-01T00:00:00Z"))}


def m3_origins(assets):
    final = {}
    for r in csv.DictReader(open(os.path.join(assets, "catalog_feed.csv"))):
        if r["is_slot_tick"] == "true":
            continue
        v = int(r["version"])
        if r["event_id"] not in final or v >= final[r["event_id"]][0]:
            final[r["event_id"]] = (v, ms(r["origin_time"]), float(r["lat"]), float(r["lon"]), float(r["magnitude"]))
    by = {}
    for v, o, lat, lon, mag in final.values():
        c = cell_id(lat, lon)
        if c and mag >= 3.0:
            by.setdefault(c, []).append(o)
    return {c: sorted(x) for c, x in by.items()}


def label(origins, t):
    """(t, t + 7 g] içinde origin var mı."""
    if not origins:
        return 0
    i = bisect.bisect_right(origins, t)
    return int(i < len(origins) and origins[i] <= t + 7 * DAY)


def load(export, run_id):
    cols = ["run_id", "region_cell", "slot_start", "is_warmup"] + FEATURES
    parts = []
    for f in glob.glob(os.path.join(export, "bounded", "region_profiles_pq", "**", "*.parquet"), recursive=True):
        t = pq.read_table(f, columns=cols)
        parts.append(t)
    import pyarrow as pa
    t = pa.concat_tables(parts)
    t = t.filter(pa.compute.equal(t["run_id"], run_id))
    t = t.sort_by([("slot_start", "ascending"), ("region_cell", "ascending")])  # dosya sırasından bağımsız
    slot = t["slot_start"].cast("int64").to_numpy()
    return {"cell": t["region_cell"].to_pylist(), "slot": slot, "warmup": t["is_warmup"].to_numpy(zero_copy_only=False),
            "X": np.column_stack([t[f].to_numpy().astype(float) for f in FEATURES])}


def brier(p, y):
    return float(np.mean((p - y) ** 2))


def calibration(p, y, bins=10):
    out = []
    for i in range(bins):
        m = (p >= i / bins) & ((p < (i + 1) / bins) if i < bins - 1 else (p <= 1.0))
        out.append({"bin": f"{i / bins:.1f}-{(i + 1) / bins:.1f}", "n": int(m.sum()),
                    "mean_forecast": float(p[m].mean()) if m.any() else None,
                    "observed": float(y[m].mean()) if m.any() else None})
    return out


def main():
    here = os.path.dirname(os.path.abspath(__file__))
    ap = argparse.ArgumentParser()
    ap.add_argument("export")
    ap.add_argument("--features-run", required=True, help="region_profiles_pq'yu üreten bounded koşu")
    ap.add_argument("--run-id", required=True, help="bu eğitim koşusunun run_id'si (benzersiz)")
    ap.add_argument("--assets", default=os.path.join(here, "..", "course-assets-v1", "course-assets-v1", "data"))
    ap.add_argument("--version", required=True, help="yeni model sürümü (var olanın üzerine yazılmaz)")
    ap.add_argument("--c", type=float, default=1.0, help="L2 düzenlileştirme (sklearn C)")
    ap.add_argument("--report")
    ap.add_argument("--verify-tol", type=float, default=1e-6,
                    help="sürüm varsa katsayılar en fazla bu kadar farklı olabilir (lbfgs, satır sırası)")
    a = ap.parse_args()
    out_root = os.path.join(here, "..", "export", "ml")
    ml_platform.ensure_new_run(a.run_id, out_root, a.export)
    t_start = int(time.time() * 1000)

    d = load(a.export, a.features_run)
    origins = m3_origins(a.assets)
    y = np.array([label(origins.get(c), t) for c, t in zip(d["cell"], d["slot"])], dtype=float)
    mature = d["slot"] + 14 * DAY <= FEED_END
    lam = {r["region_cell"]: float(r["lambda_m3_per_day"])
           for r in csv.DictReader(open(os.path.join(here, "..", "features", "f1", "cell_rates.csv")))}
    base = np.array([1 - np.exp(-7 * lam[c]) for c in d["cell"]])

    sel = {k: (d["slot"] >= lo) & (d["slot"] < hi) & mature & ~d["warmup"] for k, (lo, hi) in SPLITS.items()}
    tr = sel["train"]
    X, mu, sd = d["X"], d["X"][tr].mean(axis=0), d["X"][tr].std(axis=0)
    sd[sd == 0] = 1.0
    clf = LogisticRegression(C=a.c, max_iter=2000)
    clf.fit((X[tr] - mu) / sd, y[tr])
    coef = clf.coef_[0] / sd
    intercept = float(clf.intercept_[0] - np.sum(clf.coef_[0] * mu / sd))
    model = {"model_name": "forecast_m3_7d", "model_version": a.version, "type": "logistic", "feature_version": "f1",
             "features": FEATURES, "coefficients": {"intercept": intercept, **{f: float(c) for f, c in zip(FEATURES, coef)}}}

    p = 1.0 / (1.0 + np.exp(-(intercept + X @ coef)))
    # ml_platform.score (= Java Model.score) ile aynı mı: rastgele 1000 satır
    idx = np.random.default_rng(0).choice(len(p), size=min(1000, len(p)), replace=False)
    for i in idx:
        assert abs(ml_platform.score(model, dict(zip(FEATURES, X[i]))) - p[i]) < 1e-9
    assert np.allclose(p[tr], clf.predict_proba((X[tr] - mu) / sd)[:, 1], atol=1e-9)

    report = {"run_id": a.run_id, "features_run": a.features_run, "model": f"forecast_m3_7d/{a.version}",
              "rows": int(len(y)), "C": a.c,
              "label_rule": "M>=3, origin in (t, t+7d], final catalog (= decision at t+14d)", "splits": {}}
    for k, m in sel.items():
        b, bb = brier(p[m], y[m]), brier(base[m], y[m])
        report["splits"][k] = {"n": int(m.sum()), "positive_rate": float(y[m].mean()), "brier": b,
                               "brier_base_rate": bb, "brier_skill": 1 - b / bb if bb else None,
                               "calibration": calibration(p[m], y[m]) if k == "test_2019" else None}
    path, diff = ml_platform.save_or_verify(model, {"training": {"run_id": a.run_id, "features_run": a.features_run,
                                                                 "train": "2000-2017", "validate": "2018", "test": "2019",
                                                                 "C": a.c}}, tol=a.verify_tol)
    report["model_path"] = os.path.relpath(path, os.path.join(here, ".."))
    report["model_file"] = "verified_existing" if diff is not None else "new"
    report["max_coefficient_diff"] = diff
    # training_sets: bölmelerdeki (olgun, is_warmup hariç) satırlar; entity_id = hücre, event_ms = slot başı
    use = sel["train"] | sel["val_2018"] | sel["test_2019"]
    split = np.where(sel["train"], "train", np.where(sel["val_2018"], "val_2018", "test_2019"))[use]
    ml_platform.write_training_columns("forecast_m3_7d", a.version, a.run_id, list(np.array(d["cell"], dtype=object)[use]),
                                       d["slot"][use], FEATURES, X[use], y[use], list(split), a.features_run, out_root)
    metrics = {k: {x: v[x] for x in ("n", "positive_rate", "brier", "brier_base_rate", "brier_skill")}
               for k, v in report["splits"].items()}
    ml_platform.register(path, a.run_id, a.features_run, int(use.sum()), metrics, out_root)
    ml_platform.write_run(out_root, a.export, a.run_id, "3", a.features_run, path, t_start, int(time.time() * 1000),
                          sys.argv[1:])
    text = json.dumps(report, indent=1)
    if a.report:
        os.makedirs(os.path.dirname(a.report), exist_ok=True)
        open(a.report, "w").write(text)
    print(json.dumps({k: {x: v[x] for x in ("n", "positive_rate", "brier", "brier_base_rate", "brier_skill")}
                      for k, v in report["splits"].items()}, indent=1))
    print("model:", report["model_path"])


if __name__ == "__main__":
    main()

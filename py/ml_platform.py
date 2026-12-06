"""Ortak ML platformu, Python tarafı (spec §4.5): model JSON'u ve tek skorlama fonksiyonu.

Java'daki edu.hpdp.seismicpulse.ml.Model ile aynı biçim ve formül:
  {"model_name", "model_version", "type": "linear"|"logistic", "feature_version", "features": [...],
   "coefficients": {"intercept": b0, ad: b, ...}}
  linear → b0 + Σ b·x ; logistic → 1 / (1 + e^−(b0 + Σ b·x))
"""
import json
import math
import os
import subprocess

ROOT = os.path.join(os.path.dirname(os.path.abspath(__file__)), "..")
TRACK = "C-flink"  # Java ExperimentRuns.TRACK ile aynı


def load(name, version):
    with open(os.path.join(ROOT, "models", name, f"{version}.json")) as f:
        return json.load(f)


def save(model, extra=None, force=False):
    """Var olan bir sürümün üzerine yazmaz (o sürümle yapılmış koşular yeniden üretilemez olurdu)."""
    path = os.path.join(ROOT, "models", model["model_name"], f"{model['model_version']}.json")
    if os.path.exists(path) and not force:
        raise SystemExit(f"{path} zaten var: yeni bir sürüm adı verin (ya da bilinçli olarak force)")
    os.makedirs(os.path.dirname(path), exist_ok=True)
    with open(path, "w") as f:
        json.dump(model | (extra or {}), f, indent=1)
    return path


def save_or_verify(model, extra=None, tol=1e-9):
    """Sürüm yoksa kaydeder. Varsa üzerine yazmaz: aynı eğitim verisinden aynı modelin çıktığını doğrular (tür, özellikler,
    katsayılar en fazla tol farkla) ve var olan dosyayı döndürür. Böylece bir sürüm, JSON'u değişmeden (sha256 aynı)
    yeni bir eğitim koşusuyla platform tablolarına yeniden kaydedilebilir."""
    path = os.path.join(ROOT, "models", model["model_name"], f"{model['model_version']}.json")
    if not os.path.exists(path):
        return save(model, extra), None
    old = json.load(open(path))
    for k in ("type", "feature_version", "features"):
        if old[k] != model[k]:
            raise SystemExit(f"{path}: {k} farklı ({old[k]} ≠ {model[k]}); yeni bir sürüm adı verin")
    diff = max(abs(old["coefficients"][k] - model["coefficients"][k]) for k in model["coefficients"])
    if diff > tol:
        raise SystemExit(f"{path}: katsayılar farklı (en büyük fark {diff:.3g}); eğitim verisi değişmiş, yeni sürüm verin")
    return path, diff


def git_commit():
    """Eğitimi etkileyen dosyalarda (py/, models/, features/) değişiklik varsa -dirty."""
    try:
        c = subprocess.check_output(["git", "-C", ROOT, "rev-parse", "--short=12", "HEAD"], text=True).strip()
        dirty = subprocess.check_output(["git", "-C", ROOT, "status", "--porcelain", "--", "py", "models", "features"],
                                        text=True).strip()
        return c + ("-dirty" if dirty else "")
    except Exception:
        return "unknown"


def run_path(out_root, run_id):
    return os.path.join(out_root, "experiment_runs", f"{run_id}.parquet")


def ensure_new_run(run_id, out_root, export_root):
    """run_id benzersiz (Flink koşularıyla da): spec §5 deney 6, her sayı tek bir koşuya bağlanır."""
    import re
    if not re.fullmatch(r"[A-Za-z0-9._-]+", run_id):
        raise SystemExit("--run-id yalnız harf, rakam, . _ -")
    for p in (run_path(out_root, run_id), os.path.join(export_root, "bounded", "experiment_runs", f"{run_id}.parquet")):
        if os.path.exists(p):
            raise SystemExit(f"run_id zaten kullanılmış: {p}")


def write_run(out_root, export_root, run_id, ucs, source_run_id, model_path, start_ms, end_ms, args):
    """Eğitim koşusunun experiment_runs satırı (spec §5 deney 6, §7): Flink koşularıyla aynı kolonlar ve tipler
    (common/ExperimentRuns.java), run_kind = train. Kaynak koşunun satırından kural sürümü, L ve kural özeti alınır."""
    import pyarrow as pa
    import pyarrow.parquet as pq
    src = os.path.join(export_root, "bounded", "experiment_runs", f"{source_run_id}.parquet")
    s = pq.read_table(src).to_pylist()[0] if os.path.exists(src) else {}
    m = json.load(open(model_path))
    row = {"run_id": run_id, "track": TRACK, "run_kind": "train", "assets_version": s.get("assets_version", "course-assets-v1"),
           "code_commit": git_commit(), "rule_version": s.get("rule_version", ""), "feature_version": m["feature_version"],
           "model_versions": f"{m['model_name']}={m['model_version']}",
           "source_offsets": json.dumps({"source_run_id": source_run_id}), "replay_speed": None, "replay_offset_ms": None,
           "reorder_lateness_ms": int(s.get("reorder_lateness_ms", 0)), "start_time": start_ms, "end_time": end_ms,
           "ucs": ucs, "rules_sha256": s.get("rules_sha256", ""),
           "models_sha256": f"{m['model_name']}/{m['model_version']}={sha256(model_path)}", "args": " ".join(args)}
    ts = pa.timestamp("ms", tz="UTC")
    schema = pa.schema([pa.field(k, pa.string(), nullable=False) for k in
                        ("run_id", "track", "run_kind", "assets_version", "code_commit", "rule_version", "feature_version",
                         "model_versions", "source_offsets")]
                       + [pa.field("replay_speed", pa.string()), pa.field("replay_offset_ms", pa.int64()),
                          pa.field("reorder_lateness_ms", pa.int64(), nullable=False),
                          pa.field("start_time", ts, nullable=False), pa.field("end_time", ts)]
                       + [pa.field(k, pa.string(), nullable=False) for k in ("ucs", "rules_sha256", "models_sha256", "args")])
    path = run_path(out_root, run_id)
    os.makedirs(os.path.dirname(path), exist_ok=True)
    pq.write_table(pa.Table.from_pylist([row], schema=schema), path)
    return path


def sha256(path):
    import hashlib
    return hashlib.sha256(open(path, "rb").read()).hexdigest()


def write_training_set(model_name, version, rows, out_root, run_id):
    """training_sets (spec §4.5): model_name/model_version partition'lı Parquet; run_id = eğitim koşusu; rows: entity_id,
    event_ms, features (dict), label, split, source_run_id (özellikleri üreten bounded koşu). HDFS'e scripts/publish_ml.sh."""
    import numpy as np
    names = list(rows[0]["features"]) if rows else []
    return write_training_columns(model_name, version, run_id, [r["entity_id"] for r in rows],
                                  np.array([int(r["event_ms"]) for r in rows], dtype="int64"), names,
                                  np.array([[r["features"][f] for f in names] for r in rows], dtype=float).reshape(len(rows), len(names)),
                                  np.array([float(r["label"]) for r in rows]), [r["split"] for r in rows],
                                  [r["source_run_id"] for r in rows], out_root)


def write_training_columns(model_name, version, run_id, entity_id, event_ms, names, X, label, split, source_run_id, out_root):
    """Kolon kolon (milyonlarca satır için, UC3): X[i, j] = satır i'nin names[j] özelliği → features MAP<STRING,DOUBLE>."""
    import numpy as np
    import pyarrow as pa
    import pyarrow.parquet as pq
    n, k = len(entity_id), len(names)
    d = os.path.join(out_root, "training_sets", f"model_name={model_name}", f"model_version={version}")
    os.makedirs(d, exist_ok=True)
    features = pa.MapArray.from_arrays(pa.array(np.arange(0, n * k + 1, k, dtype="int32")),
                                       pa.array(np.tile(np.array(names, dtype=object), n), type=pa.string()),
                                       pa.array(np.asarray(X, dtype=float).reshape(-1)))
    src = source_run_id if isinstance(source_run_id, list) else [source_run_id] * n
    t = pa.table({"run_id": pa.array([run_id] * n, pa.string()), "entity_id": pa.array(entity_id, pa.string()),
                  "event_ms": pa.array(event_ms, pa.int64()), "features": features,
                  "label": pa.array(label, pa.float64()), "split": pa.array(split, pa.string()),
                  "source_run_id": pa.array(src, pa.string())})
    path = os.path.join(d, "part-0.parquet")
    pq.write_table(t, path, row_group_size=1_000_000)
    return path


def register(model_path, run_id, source_run_id, training_rows, metrics, out_root):
    """model_registry (spec §4.5): sürüm başına bir satır (katsayılar, sha256, eğitim koşusu run_id, özellik koşusu
    source_run_id, metrikler, commit). Aynı sürüm yeniden kaydedilirse satır yenilenir (JSON aynı, sha256 aynı)."""
    from datetime import datetime, timezone
    import pyarrow as pa
    import pyarrow.parquet as pq
    m = json.load(open(model_path))
    commit = git_commit()
    row = {"run_id": run_id, "model_name": m["model_name"], "model_version": m["model_version"], "type": m["type"],
           "feature_version": m["feature_version"], "features": json.dumps(m["features"]),
           "coefficients": json.dumps(m["coefficients"]), "model_sha256": sha256(model_path),
           "source_run_id": source_run_id, "training_rows": int(training_rows), "metrics": json.dumps(metrics),
           "code_commit": commit, "created_at": datetime.now(timezone.utc).isoformat(timespec="seconds")}
    d = os.path.join(out_root, "model_registry")
    os.makedirs(d, exist_ok=True)
    path = os.path.join(d, f"{m['model_name']}__{m['model_version']}.parquet")
    pq.write_table(pa.table({k: [v] for k, v in row.items()}), path)
    return path


def score(model, x):
    z = model["coefficients"]["intercept"] + sum(model["coefficients"][f] * float(x[f]) for f in model["features"])
    if model["type"] == "logistic":
        return 1.0 / (1.0 + math.exp(-z)) if z >= 0 else math.exp(z) / (1.0 + math.exp(z))
    if model["type"] == "linear":
        return z
    raise ValueError(model["type"])


def _self_test():
    m = {"model_name": "eew_magnitude", "model_version": "t", "type": "linear", "feature_version": "x",
         "features": ["a", "b"], "coefficients": {"intercept": 1.5, "a": 2.0, "b": -0.5}}
    assert abs(score(m, {"a": 3, "b": 4}) - 5.5) < 1e-12  # Java ModelTest ile aynı vektör
    assert abs(score(dict(m, type="logistic"), {"a": 3, "b": 4}) - 1 / (1 + math.exp(-5.5))) < 1e-12
    print("ml_platform self-test OK")


if __name__ == "__main__":
    _self_test()

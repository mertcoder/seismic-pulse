package edu.hpdp.seismicpulse.common;

import java.io.Serializable;
import java.time.Instant;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.Map;
import java.util.Set;
import java.util.TreeSet;
import java.util.stream.Collectors;

/**
 * Bir koşunun bütün parametreleri. Live ve bounded aynı sınıfı kullanır; tek fark {@link #mode}.
 *
 * <pre>
 * --mode live|bounded        --run-id ID (benzersiz; experiment_runs'ta varsa job başlamaz)
 * --rule-version v1          jar'daki rules/v1.yaml
 * --uc 1,2,3,4               çalışacak use case'ler (boş = yalnız altyapı)
 * --lateness-ms 1000         UC1 reorder L (1000 | 5000)
 * --start ISO --end ISO      kaynakta okunacak event-time aralığı (Kafka timestamp'ine göre); yoksa baştan / live'da sonsuz,
 *                            bounded'da job başlarken kaydedilen son offset'ler
 * --bootstrap kafka:19092    --chunks-topic seis.waveform.chunks   --catalog-topic seis.catalog.feed
 * --catalog-start ISO        katalog başlangıcı (varsayılan rules uc3.warmup_from = 2019-06-04; UC2/UC3)
 * --catalog-end ISO          katalog sonu (bounded; varsayılan job başlarken topic'te olan her şey)
 * --uc3-live-from ISO        bu andan önceki UC3 slotları is_warmup (varsayılan rules uc3.live_from = 2019-07-04)
 * --model-versions forecast_m3_7d=v1   skorlanacak modeller (jar'daki models/&lt;ad&gt;/&lt;sürüm&gt;.json)
 * --out hdfs://namenode:8020/seismic   tablolar OUT/&lt;live|bounded&gt;/&lt;tablo&gt;/ altına (kursun DDL düzeni)
 * --checkpoint-ms 60000      --idle-ms 0 (kapalı)
 * --topics true|false        türetilmiş topic'ler seis.triggers / seis.candidates / seis.predictions (varsayılan: live'da
 *                            açık, bounded'da kapalı; bkz. TopicSink)
 * --resume                   checkpoint'ten devam (infra/flink-run.sh -s &lt;chk&gt; ...): run_id aynı kalır
 * Provenance (infra/run-job.sh doldurur): --code-commit SHA  --replay-speed 60  --replay-offset-ms N
 *                            --assets-version course-assets-v1  --model-versions ...
 * </pre>
 */
public final class RunConfig implements Serializable {
    public static final String LIVE = "live", BOUNDED = "bounded";

    public final String mode, runId, ruleVersion, bootstrap, chunksTopic, catalogTopic, out, group;
    public final Set<Integer> ucs;
    public final long latenessMs, checkpointMs, idleMs;
    public final Long startMs, endMs, replayOffsetMs, catalogStartMs, catalogEndMs, uc3LiveFromMs;
    public final String codeCommit, replaySpeed, assetsVersion, featureVersion, modelVersions;
    public final Map<String, String> raw;
    /** Checkpoint/savepoint'ten devam (flink run -s): run_id zaten var, experiment_runs satırına dokunulmaz. */
    public final boolean resume;
    /** Türetilmiş Kafka topic'lerine yaz ({@link TopicSink}). */
    public final boolean topics;

    private RunConfig(Map<String, String> a) {
        raw = Collections.unmodifiableMap(new HashMap<>(a));
        mode = a.getOrDefault("mode", LIVE);
        if (!LIVE.equals(mode) && !BOUNDED.equals(mode)) throw new IllegalArgumentException("--mode live|bounded");
        runId = required(a, "run-id");
        if (!runId.matches("[A-Za-z0-9._-]+")) throw new IllegalArgumentException("--run-id yalnız harf, rakam, . _ -");
        ruleVersion = a.getOrDefault("rule-version", "v1");
        ucs = parseUcs(a.getOrDefault("uc", ""));
        latenessMs = Long.parseLong(a.getOrDefault("lateness-ms", "1000"));
        checkpointMs = Long.parseLong(a.getOrDefault("checkpoint-ms", "60000"));
        idleMs = Long.parseLong(a.getOrDefault("idle-ms", "0"));
        startMs = time(a.get("start"));
        endMs = time(a.get("end"));
        catalogStartMs = time(a.get("catalog-start"));
        catalogEndMs = time(a.get("catalog-end"));
        uc3LiveFromMs = time(a.get("uc3-live-from"));
        bootstrap = a.getOrDefault("bootstrap", "kafka:19092");
        chunksTopic = a.getOrDefault("chunks-topic", "seis.waveform.chunks");
        catalogTopic = a.getOrDefault("catalog-topic", "seis.catalog.feed");
        out = a.getOrDefault("out", "hdfs://namenode:8020/seismic");
        group = a.getOrDefault("group", "seismic-" + runId);
        codeCommit = a.getOrDefault("code-commit", "unknown");
        replaySpeed = a.get("replay-speed");
        replayOffsetMs = a.containsKey("replay-offset-ms") ? Long.parseLong(a.get("replay-offset-ms")) : null;
        assetsVersion = a.getOrDefault("assets-version", "course-assets-v1");
        if (a.containsKey("feature-version")) {
            throw new IllegalArgumentException("--feature-version yok: feature_version kural dosyasından (uc3.feature_version)");
        }
        featureVersion = null;
        modelVersions = a.getOrDefault("model-versions", "");
        resume = Boolean.parseBoolean(a.getOrDefault("resume", "false"));
        topics = Boolean.parseBoolean(a.getOrDefault("topics", String.valueOf(LIVE.equals(mode))));
    }

    public static RunConfig parse(String[] argv) {
        Map<String, String> m = new HashMap<>();
        for (int i = 0; i < argv.length; i++) {
            if (!argv[i].startsWith("--")) throw new IllegalArgumentException("Beklenmeyen argüman: " + argv[i]);
            String k = argv[i].substring(2);
            m.put(k, i + 1 < argv.length && !argv[i + 1].startsWith("--") ? argv[++i] : "true");
        }
        return new RunConfig(m);
    }

    public boolean live() {
        return LIVE.equals(mode);
    }

    public boolean bounded() {
        return BOUNDED.equals(mode);
    }

    /** Kursun DDL düzeni: OUT/live/&lt;tablo&gt;/ (Avro) ve OUT/bounded/&lt;tablo&gt;/ (Parquet). */
    public String tableDir(String table) {
        return out + "/" + mode + "/" + table;
    }

    public String ucsString() {
        return ucs.stream().map(String::valueOf).collect(Collectors.joining(","));
    }

    private static Set<Integer> parseUcs(String s) {
        Set<Integer> out = new TreeSet<>();
        Arrays.stream(s.split(",")).map(String::trim).filter(x -> !x.isEmpty()).forEach(x -> {
            int uc = Integer.parseInt(x);
            if (uc < 1 || uc > 4) throw new IllegalArgumentException("--uc 1..4");
            out.add(uc);
        });
        return Collections.unmodifiableSet(out);
    }

    private static Long time(String iso) {
        return iso == null ? null : Instant.parse(iso).toEpochMilli();
    }

    private static String required(Map<String, String> a, String k) {
        String v = a.get(k);
        if (v == null || v.isBlank() || "true".equals(v)) throw new IllegalArgumentException("--" + k + " zorunlu");
        return v;
    }
}

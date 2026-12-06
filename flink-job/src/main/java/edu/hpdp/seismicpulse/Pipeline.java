package edu.hpdp.seismicpulse;

import edu.hpdp.seismicpulse.common.Contract;
import edu.hpdp.seismicpulse.common.ContractSink;
import edu.hpdp.seismicpulse.common.Msg;
import edu.hpdp.seismicpulse.common.PartitionClock;
import edu.hpdp.seismicpulse.common.Rules;
import edu.hpdp.seismicpulse.common.RunConfig;
import edu.hpdp.seismicpulse.common.TopicSink;
import edu.hpdp.seismicpulse.uc1.TriggerEvent;
import edu.hpdp.seismicpulse.uc1.Uc1Operator;
import edu.hpdp.seismicpulse.uc1.Uc1Params;
import edu.hpdp.seismicpulse.uc2.CatalogMsg;
import edu.hpdp.seismicpulse.uc2.PreliminaryEvent;
import edu.hpdp.seismicpulse.uc2.Uc2Associator;
import edu.hpdp.seismicpulse.uc2.Uc2Operator;
import edu.hpdp.seismicpulse.uc2.Uc2Params;
import edu.hpdp.seismicpulse.ml.DelayedLabelJoin;
import edu.hpdp.seismicpulse.ml.LabelEvent;
import edu.hpdp.seismicpulse.ml.MlRecords;
import edu.hpdp.seismicpulse.ml.Model;
import edu.hpdp.seismicpulse.ml.PredictionEvent;
import edu.hpdp.seismicpulse.uc3.Uc3Operator;
import edu.hpdp.seismicpulse.uc4.Uc4Operator;
import edu.hpdp.seismicpulse.uc4.Uc4Params;
import edu.hpdp.seismicpulse.uc3.Uc3Params;
import org.apache.avro.generic.GenericRecord;
import org.apache.flink.streaming.api.datastream.DataStream;
import org.apache.flink.streaming.api.datastream.SingleOutputStreamOperator;
import org.apache.flink.streaming.api.functions.sink.v2.DiscardingSink;

/**
 * Tek pipeline: live ve bounded aynı grafiği kurar (spec §5 "same code"). Fark yalnızca kaynağın sınırı
 * ve sink biçimi ({@link ContractSink}).
 *
 * UC1 (Faz 2), UC2 (Faz 3), UC3 (Faz 4), UC4 (Faz 5).
 */
public final class Pipeline {
    private Pipeline() {}

    /** Kaynak watermark'ı L + en uzun chunk kadar geride: UC1'in sonradan yayacağı trigger'lar geç kalmasın. */
    public static long watermarkLagMs(RunConfig cfg, Rules rules) {
        return cfg.latenessMs + rules.l("uc1.max_chunk_ms");
    }

    /** --start/--end: chunk'lar start_event_ms ∈ [start, end) ile süzülür; heartbeat'ler saati ilerletmek için geçer. */
    public static DataStream<Msg> inWindow(DataStream<Msg> chunks, RunConfig cfg) {
        if (cfg.startMs == null && cfg.endMs == null) return chunks;
        long lo = cfg.startMs == null ? Long.MIN_VALUE : cfg.startMs, hi = cfg.endMs == null ? Long.MAX_VALUE : cfg.endMs;
        return chunks.filter(m -> !m.isChunk() || (m.eventMs >= lo && m.eventMs < hi)).name("window").uid("window");
    }

    public static void build(DataStream<Msg> chunks, DataStream<CatalogMsg> catalog, RunConfig cfg, Rules rules) {
        if (cfg.ucs.contains(3)) uc3(catalog, cfg, rules);
        if (cfg.ucs.contains(2) && !cfg.ucs.contains(1)) throw new IllegalArgumentException("UC2, UC1'in trigger'larını kullanır: --uc 1,2");
        if (cfg.ucs.contains(4) && !cfg.ucs.contains(2)) throw new IllegalArgumentException("UC4, UC1+UC2'yi kullanır: --uc 1,2,4");
        if (cfg.ucs.contains(1)) {
            SingleOutputStreamOperator<TriggerEvent> triggers = uc1(chunks, cfg, rules);
            if (cfg.ucs.contains(2)) {
                Uc2Streams candidates = uc2(triggers, catalog, cfg, rules);
                if (cfg.ucs.contains(4)) uc4(triggers, candidates, cfg, rules);
            }
        } else if (chunks != null) {
            // Altyapı koşusu: veri okunur, partition saati işler, çıktı yok.
            SingleOutputStreamOperator<Msg> onTime = partitionClock(chunks, cfg.latenessMs);
            onTime.sinkTo(new DiscardingSink<>()).name("no-uc").uid("no-uc");
            onTime.getSideOutput(PartitionClock.TOO_LATE).sinkTo(new DiscardingSink<>()).name("no-uc-late").uid("no-uc-late");
        }
    }

    /** UC1: istasyon trigger'ları + dakikalık station_health. Trigger akışı UC2'nin girdisidir. */
    public static SingleOutputStreamOperator<TriggerEvent> uc1(DataStream<Msg> chunks, RunConfig cfg, Rules rules) {
        SingleOutputStreamOperator<TriggerEvent> triggers = chunks.keyBy(m -> m.partition)
                .process(new Uc1Operator(Uc1Params.of(rules, cfg.latenessMs), cfg.runId)).name("uc1-station").uid("uc1-station");
        String runId = cfg.runId;
        DataStream<GenericRecord> trigRows = triggers.map(t -> t.toAvro(runId))
                .returns(Contract.typeInfo(Contract.TRIGGERS)).name("triggers-avro");
        ContractSink.write(trigRows, cfg, Contract.TRIGGERS, "rule_version=" + rules.version, "trigger_event_ms");
        TopicSink.write(trigRows, cfg, TopicSink.TRIGGERS, "seed_id", java.util.Map.of("rule_version", rules.version));
        ContractSink.write(triggers.getSideOutput(Uc1Operator.HEALTH), cfg, Contract.STATION_HEALTH, "", "minute_event_ms");
        DataStream<GenericRecord> late = triggers.getSideOutput(Uc1Operator.TOO_LATE).map(m -> {
            org.apache.avro.generic.GenericData.Record r = Contract.record(Contract.LATE_CHUNKS);
            r.put("run_id", runId);
            r.put("seed_id", m.seedId);
            r.put("start_event_ms", m.eventMs);
            r.put("end_event_ms", m.endMs());
            r.put("partition", m.partition);
            return (GenericRecord) r;
        }).returns(Contract.typeInfo(Contract.LATE_CHUNKS)).name("late-chunks-avro");
        ContractSink.write(late, cfg, Contract.LATE_CHUNKS, "rule_version=" + rules.version, "start_event_ms");
        return triggers;
    }

    /** UC2 çıkışları: candidates_avro satırları, UC4'e PRELIMINARY'ler ve büyüklük etiketleri. */
    public record Uc2Streams(DataStream<GenericRecord> rows, DataStream<PreliminaryEvent> preliminary,
                             DataStream<LabelEvent> labels) {}

    /**
     * UC2, iki tek anahtarlı operatör (düşük hacim; event-time ajandası): association yalnız trigger'larla (watermark
     * dalga formundan; PRELIMINARY katalogu beklemez), eşleştirme kapanan adaylar + katalogla. Satırlar birleşip tek
     * candidates_avro'ya yazılır.
     */
    public static Uc2Streams uc2(DataStream<TriggerEvent> triggers, DataStream<CatalogMsg> catalog, RunConfig cfg, Rules rules) {
        Uc2Params params = Uc2Params.of(rules);
        SingleOutputStreamOperator<GenericRecord> assoc = triggers.filter(TriggerEvent::isOn).name("trigger-on")
                .keyBy(t -> 0)
                .process(new Uc2Associator(params, cfg.runId))
                .returns(Contract.typeInfo(Contract.CANDIDATES))
                .name("uc2-association").uid("uc2-association").setParallelism(1).setMaxParallelism(1);
        SingleOutputStreamOperator<GenericRecord> match = assoc.getSideOutput(Uc2Associator.CLOSED).keyBy(c -> 0)
                .connect(catalog.filter(CatalogMsg::isPublication).name("publications").setParallelism(1).keyBy(m -> 0))
                .process(new Uc2Operator(params, cfg.runId))
                .returns(Contract.typeInfo(Contract.CANDIDATES))
                .name("uc2-matching").uid("uc2-matching").setParallelism(1).setMaxParallelism(1);
        DataStream<GenericRecord> rows = assoc.union(match);
        ContractSink.write(rows, cfg, Contract.CANDIDATES, "rule_version=" + rules.version, "first_trigger_event_ms");
        TopicSink.write(rows, cfg, TopicSink.CANDIDATES, "candidate_id", java.util.Map.of("rule_version", rules.version));
        return new Uc2Streams(rows, assoc.getSideOutput(Uc2Associator.PRELIMINARY), match.getSideOutput(Uc2Operator.LABELS));
    }

    /**
     * UC4: UC1'in P özellikleri + UC2'nin PRELIMINARY'leri → uc4_features_avro; model verildiyse eew_magnitude
     * tahminleri ve UC2'nin katalog eşleşmesinden gelen büyüklük etiketleriyle ortak gecikmeli join.
     */
    public static void uc4(SingleOutputStreamOperator<TriggerEvent> uc1, Uc2Streams uc2, RunConfig cfg, Rules rules) {
        String mv = Model.versionFor(cfg.modelVersions, Uc4Operator.MODEL_NAME);
        SingleOutputStreamOperator<GenericRecord> f = uc1.getSideOutput(Uc1Operator.PWAVE).keyBy(x -> 0)
                .connect(uc2.preliminary().keyBy(x -> 0))
                .process(new Uc4Operator(Uc4Params.of(rules), cfg.runId, mv))
                .returns(Contract.typeInfo(Contract.UC4_FEATURES))
                .name("uc4-magnitude").uid("uc4-magnitude").setParallelism(1).setMaxParallelism(1);
        ContractSink.write(f, cfg, Contract.UC4_FEATURES, "rule_version=" + rules.version, "event_ms");
        ml(f.getSideOutput(Uc4Operator.PREDICTIONS), uc2.labels(), Uc4Operator.MODEL_NAME, mv, cfg, rules);
    }

    /** UC3: bölge profilleri, tahmin, etiket, değerlendirme (yalnız katalog; tek anahtar, sıra = topic sırası). */
    public static void uc3(DataStream<CatalogMsg> catalog, RunConfig cfg, Rules rules) {
        String mv = Model.versionFor(cfg.modelVersions, Uc3Operator.MODEL_NAME);
        SingleOutputStreamOperator<GenericRecord> profiles = catalog.keyBy(m -> 0)
                .process(new Uc3Operator(Uc3Params.of(rules, cfg.uc3LiveFromMs), cfg.runId, mv))
                .returns(Contract.typeInfo(Contract.REGION_PROFILES))
                .name("uc3-regions").uid("uc3-regions").setParallelism(1).setMaxParallelism(1);
        ContractSink.write(profiles, cfg, Contract.REGION_PROFILES, "rule_version=" + rules.version, "slot_start");
        ml(profiles.getSideOutput(Uc3Operator.PREDICTIONS), profiles.getSideOutput(Uc3Operator.LABELS),
                Uc3Operator.MODEL_NAME, mv, cfg, rules);
    }

    /**
     * Ortak ML platformu çıkışı (spec §4.5): predictions_avro (model verildiyse), labels_avro ve ortak gecikmeli etiket
     * join'iyle evaluation_avro. Partition'lar model_name[/model_version]/dt.
     */
    public static void ml(DataStream<PredictionEvent> predictions, DataStream<LabelEvent> labels, String modelName,
                          String modelVersion, RunConfig cfg, Rules rules) {
        String runId = cfg.runId, model = "model_name=" + modelName;
        ContractSink.write(labels.map(l -> MlRecords.label(runId, l)).returns(Contract.typeInfo(Contract.LABELS))
                .name(modelName + "-labels"), cfg, Contract.LABELS, model, "event_ms");
        if (modelVersion == null) return;
        String part = model + "/model_version=" + modelVersion;
        DataStream<GenericRecord> preds = predictions.map(p -> MlRecords.prediction(runId, p))
                .returns(Contract.typeInfo(Contract.PREDICTIONS)).name(modelName + "-predictions");
        ContractSink.write(preds, cfg, Contract.PREDICTIONS, part, "event_ms");
        TopicSink.write(preds, cfg, TopicSink.PREDICTIONS, "entity_id",
                java.util.Map.of("model_name", modelName, "model_version", modelVersion));
        DataStream<GenericRecord> eval = predictions.keyBy(PredictionEvent::joinKey)
                .connect(labels.keyBy(LabelEvent::joinKey))
                .process(new DelayedLabelJoin(rules.l("ml.join_retention_days") * 86_400_000L))
                .name(modelName + "-label-join").uid(modelName + "-label-join")
                .map(e -> MlRecords.evaluation(runId, e)).returns(Contract.typeInfo(Contract.EVALUATION))
                .name(modelName + "-evaluation");
        ContractSink.write(eval, cfg, Contract.EVALUATION, part, "event_ms");
    }

    /** Heartbeat'ler burada tüketilir; "too late" kararı partition'ın kendi saatine göre verilir (UC1'siz koşular). */
    public static SingleOutputStreamOperator<Msg> partitionClock(DataStream<Msg> in, long latenessMs) {
        return in.keyBy(m -> m.partition).process(new PartitionClock(latenessMs)).name("partition-clock").uid("partition-clock");
    }
}

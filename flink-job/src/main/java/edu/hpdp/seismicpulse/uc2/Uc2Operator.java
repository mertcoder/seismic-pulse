package edu.hpdp.seismicpulse.uc2;

import edu.hpdp.seismicpulse.common.Contract;
import edu.hpdp.seismicpulse.common.Stations;
import org.apache.avro.generic.GenericData;
import org.apache.avro.generic.GenericRecord;
import org.apache.flink.api.common.functions.OpenContext;
import org.apache.flink.api.common.state.ValueState;
import org.apache.flink.api.common.state.ValueStateDescriptor;
import org.apache.flink.streaming.api.functions.co.KeyedCoProcessFunction;
import org.apache.flink.util.Collector;

import java.util.ArrayList;

/**
 * UC2 eşleştirme operatörü: tek anahtar (0), girdi 1 {@link Uc2Associator}'ın kapattığı adaylar, girdi 2 katalog.
 * Girdiler {@link Uc2Engine} (MATCH rolü) ajandasına girer; event-time timer'ı (watermark iki girdinin minimumu)
 * ajandayı zaman sırasıyla işletir. Çıktı: candidates_avro satırları (MATCHED, UNMATCHED, REVISED); yan çıktı UC4
 * etiketleri. Aday, ASSOCIATE'te watermark − pay geçince yayıldığı için burada da aynı pay korunur (geç kalmaz).
 */
public class Uc2Operator extends KeyedCoProcessFunction<Integer, Uc2Engine.Candidate, CatalogMsg, GenericRecord> {
    private static final org.slf4j.Logger LOG = org.slf4j.LoggerFactory.getLogger(Uc2Operator.class);
    public static final org.apache.flink.util.OutputTag<edu.hpdp.seismicpulse.ml.LabelEvent> LABELS =
            new org.apache.flink.util.OutputTag<>("uc2-uc4-labels",
                    org.apache.flink.api.common.typeinfo.TypeInformation.of(edu.hpdp.seismicpulse.ml.LabelEvent.class)) {};
    private final Uc2Params params;
    private final String runId;
    private transient Stations stations;
    private transient ValueState<Uc2Engine> engine;

    public Uc2Operator(Uc2Params params, String runId) {
        this.params = params;
        this.runId = runId;
    }

    private transient volatile long lateItems, ignoredFar, ignoredOld;

    @Override
    public void open(OpenContext ctx) {
        stations = Stations.load();
        engine = getRuntimeContext().getState(new ValueStateDescriptor<>("uc2-engine", Uc2Engine.class));
        // Beklenen 0: watermark'ı (− pay) geçtikten sonra gelen girdi. Flink UI / REST metriklerinde görünür.
        getRuntimeContext().getMetricGroup().gauge("uc2LateItems", () -> lateItems);
        getRuntimeContext().getMetricGroup().gauge("uc2IgnoredFarEvents", () -> ignoredFar);
        getRuntimeContext().getMetricGroup().gauge("uc2IgnoredOldVersions", () -> ignoredOld);
    }

    private Uc2Engine engine() throws Exception {
        Uc2Engine e = engine.value();
        return e == null ? new Uc2Engine(Uc2Engine.Role.MATCH) : e;
    }

    @Override
    public void processElement1(Uc2Engine.Candidate c, Context ctx, Collector<GenericRecord> out) throws Exception {
        Uc2Engine e = engine();
        long closeMs = c.firstMs + params.assocWindowMs();
        e.addClosed(c, closeMs);
        ctx.timerService().registerEventTimeTimer(closeMs + params.agendaSlackMs());
        engine.update(e);
    }

    @Override
    public void processElement2(CatalogMsg m, Context ctx, Collector<GenericRecord> out) throws Exception {
        if (!m.isPublication()) return;
        Uc2Engine e = engine();
        e.addPublication(m);
        ctx.timerService().registerEventTimeTimer(m.timeMs + params.agendaSlackMs());
        engine.update(e);
    }

    @Override
    public void onTimer(long ts, OnTimerContext ctx, Collector<GenericRecord> out) throws Exception {
        Uc2Engine e = engine();
        long wm = Math.max(ts, ctx.timerService().currentWatermark());
        e.advance(wm, stations, params, new Uc2Engine.Out() {
            @Override
            public void candidate(Uc2Engine.Candidate c, String state, long t, Uc2Engine.Event matched) {
                out.collect(row(runId, c, state, t, matched));
            }

            @Override
            public void label(Uc2Engine.Candidate c, Uc2Engine.Event e, int version, long eventMs) {
                ctx.output(LABELS, new edu.hpdp.seismicpulse.ml.LabelEvent("eew_magnitude", c.id, c.firstMs, e.magnitude,
                        version, eventMs, e.id + "/" + e.version));
            }
        });
        Long next = e.nextTime();
        if (next != null) ctx.timerService().registerEventTimeTimer(next + params.agendaSlackMs());
        if (e.lateItems > lateItems) {
            LOG.warn("UC2: {} girdi watermark − pay geçtikten sonra geldi (toplam)", e.lateItems);
        }
        lateItems = e.lateItems;
        ignoredFar = e.ignoredFarEvents;
        ignoredOld = e.ignoredOldVersions;
        engine.update(e);
    }

    static GenericRecord row(String runId, Uc2Engine.Candidate c, String state, long stateEventMs, Uc2Engine.Event matched) {
        GenericData.Record r = Contract.record(Contract.CANDIDATES);
        r.put("run_id", runId);
        r.put("candidate_id", c.id);
        r.put("state", state);
        r.put("first_trigger_event_ms", c.firstMs);
        r.put("stations", new ArrayList<>(c.stations));
        r.put("catalog_event_id", matched == null ? null : matched.id);
        r.put("catalog_version", matched == null ? null : matched.version);
        r.put("state_event_ms", stateEventMs);
        return r;
    }
}

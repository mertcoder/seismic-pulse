package edu.hpdp.seismicpulse.uc2;

import edu.hpdp.seismicpulse.common.Stations;
import edu.hpdp.seismicpulse.uc1.TriggerEvent;
import org.apache.avro.generic.GenericRecord;
import org.apache.flink.api.common.functions.OpenContext;
import org.apache.flink.api.common.state.ValueState;
import org.apache.flink.api.common.state.ValueStateDescriptor;
import org.apache.flink.api.common.typeinfo.TypeInformation;
import org.apache.flink.streaming.api.functions.KeyedProcessFunction;
import org.apache.flink.util.Collector;
import org.apache.flink.util.OutputTag;

/**
 * UC2 association (tek anahtar 0, yalnız trigger'lar): {@link Uc2Engine} ASSOCIATE rolü. Watermark yalnız dalga formu
 * kaynağından gelir; PRELIMINARY (UC4'e) katalog topic'inin ilerleyişini beklemez.
 * Çıktı: candidates_avro satırları (PRELIMINARY, CONFIRMED, DISCARDED, PENDING_VALIDATION); yan çıktılar PRELIMINARY
 * (UC4) ve CLOSED (≥ 4 istasyonla kapanan aday → {@link Uc2Operator} eşleştirme).
 */
public class Uc2Associator extends KeyedProcessFunction<Integer, TriggerEvent, GenericRecord> {
    private static final org.slf4j.Logger LOG = org.slf4j.LoggerFactory.getLogger(Uc2Associator.class);
    public static final OutputTag<PreliminaryEvent> PRELIMINARY =
            new OutputTag<>("uc2-preliminary", TypeInformation.of(PreliminaryEvent.class)) {};
    public static final OutputTag<Uc2Engine.Candidate> CLOSED =
            new OutputTag<>("uc2-closed", TypeInformation.of(Uc2Engine.Candidate.class)) {};
    private final Uc2Params params;
    private final String runId;
    private transient Stations stations;
    private transient ValueState<Uc2Engine> engine;
    private transient volatile long lateItems;

    public Uc2Associator(Uc2Params params, String runId) {
        this.params = params;
        this.runId = runId;
    }

    @Override
    public void open(OpenContext ctx) {
        stations = Stations.load();
        engine = getRuntimeContext().getState(new ValueStateDescriptor<>("uc2-assoc", Uc2Engine.class));
        getRuntimeContext().getMetricGroup().gauge("uc2LateItems", () -> lateItems);
    }

    private Uc2Engine engine() throws Exception {
        Uc2Engine e = engine.value();
        return e == null ? new Uc2Engine(Uc2Engine.Role.ASSOCIATE) : e;
    }

    @Override
    public void processElement(TriggerEvent t, Context ctx, Collector<GenericRecord> out) throws Exception {
        if (!t.isOn()) return;
        Uc2Engine e = engine();
        e.addTrigger(t);
        ctx.timerService().registerEventTimeTimer(t.timeMs + params.agendaSlackMs());
        engine.update(e);
    }

    @Override
    public void onTimer(long ts, OnTimerContext ctx, Collector<GenericRecord> out) throws Exception {
        Uc2Engine e = engine();
        e.advance(Math.max(ts, ctx.timerService().currentWatermark()), stations, params, new Uc2Engine.Out() {
            @Override
            public void candidate(Uc2Engine.Candidate c, String state, long t, Uc2Engine.Event matched) {
                out.collect(Uc2Operator.row(runId, c, state, t, matched));
            }

            @Override
            public void preliminary(Uc2Engine.Candidate c, long eventMs) {
                PreliminaryEvent p = new PreliminaryEvent();
                p.candidateId = c.id;
                p.firstTriggerMs = c.firstMs;
                p.seeds.addAll(c.stations.subList(0, 3));
                p.triggerMs.addAll(c.triggerMs.subList(0, 3));
                ctx.output(PRELIMINARY, p);
            }

            @Override
            public void closed(Uc2Engine.Candidate c, long closeMs) {
                ctx.output(CLOSED, c);
            }
        });
        Long next = e.nextTime();
        if (next != null) ctx.timerService().registerEventTimeTimer(next + params.agendaSlackMs());
        if (e.lateItems > lateItems) LOG.warn("UC2 association: {} trigger watermark − pay geçtikten sonra geldi", e.lateItems);
        lateItems = e.lateItems;
        engine.update(e);
    }
}

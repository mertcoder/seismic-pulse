package edu.hpdp.seismicpulse.uc2;

import edu.hpdp.seismicpulse.uc1.TriggerEvent;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Random;

import static edu.hpdp.seismicpulse.uc2.Uc2EngineTest.P;
import static edu.hpdp.seismicpulse.uc2.Uc2EngineTest.ST;
import static edu.hpdp.seismicpulse.uc2.Uc2EngineTest.T;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Bölünmüş UC2 (ASSOCIATE → MATCH) tek motorla (BOTH) aynı satırları, PRELIMINARY'leri ve etiketleri verir:
 * rastgele trigger kümeleri, yayınlar, revizyonlar (konum, büyüklük, zaman), geç katalog; adım adım watermark.
 */
class Uc2SplitTest {
    static final String[] SEEDS = {"CI.CLC..HHZ", "CI.TOW2..HHZ", "CI.SRT..HHZ", "CI.JRC2..HHZ", "CI.SLA..HHZ"};

    record In(long time, TriggerEvent trig, CatalogMsg pub) {}

    static List<In> scenario(long seed) {
        Random r = new Random(seed);
        List<In> in = new ArrayList<>();
        long t = T;
        for (int k = 0; k < 120; k++) {
            t += 5_000 + r.nextInt(90_000);
            int n = 1 + r.nextInt(5);
            List<String> st = new ArrayList<>(List.of(SEEDS));
            Collections.shuffle(st, r);
            for (int j = 0; j < n; j++) {
                long tt = t + j * (500L + r.nextInt(6_000));
                in.add(new In(tt, new TriggerEvent(st.get(j), "TRIGGER_ON", tt, 5.0, 0), null));
            }
            if (r.nextDouble() < 0.7) { // katalog olayı: origin 0–40 s önce, yayın 2–30 dk sonra; bazen revizyon
                String id = "ev" + k;
                long origin = t - r.nextInt(40_000);
                double lat = 35.5 + r.nextDouble() * 0.6, lon = -117.9 + r.nextDouble() * 0.6;
                long avail = t + 120_000 + r.nextInt(1_800_000);
                in.add(new In(avail, null, CatalogMsg.publication(id, 1, avail, origin, lat, lon, 2.5 + r.nextDouble() * 2)));
                if (r.nextDouble() < 0.4) {
                    long a2 = avail + 600_000 + r.nextInt(3_600_000);
                    in.add(new In(a2, null, CatalogMsg.publication(id, 2, a2, origin + r.nextInt(20_000) - 10_000,
                            lat + (r.nextDouble() - 0.5) * 0.3, lon, 2.5 + r.nextDouble() * 2)));
                }
            }
            if (r.nextDouble() < 0.05) { // geç katalog (UNMATCHED → MATCHED)
                long a3 = t + 25 * 3_600_000L;
                in.add(new In(a3, null, CatalogMsg.publication("late" + k, 1, a3, t - 5_000, 35.8, -117.6, 3.3)));
            }
        }
        in.sort((a, b) -> Long.compare(a.time, b.time));
        return in;
    }

    static String row(Uc2Engine.Candidate c, String s, long t, Uc2Engine.Event m) {
        return c.id + " " + s + "@" + t + (m == null ? "" : ":" + m.id + "/" + m.version) + " " + c.stations;
    }

    @Test
    void splitEqualsSingleEngine() {
        java.util.Set<String> seen = new java.util.TreeSet<>();
        for (long seed = 1; seed <= 20; seed++) {
            List<In> in = scenario(seed);
            List<String> one = new ArrayList<>(), two = new ArrayList<>();
            Uc2Engine both = new Uc2Engine();
            Uc2Engine assoc = new Uc2Engine(Uc2Engine.Role.ASSOCIATE), match = new Uc2Engine(Uc2Engine.Role.MATCH);
            Uc2Engine.Out o1 = new Uc2Engine.Out() {
                public void candidate(Uc2Engine.Candidate c, String s, long t, Uc2Engine.Event m) { one.add(row(c, s, t, m)); }
                public void preliminary(Uc2Engine.Candidate c, long t) { one.add("P " + c.id + "@" + t + " " + c.stations); }
                public void label(Uc2Engine.Candidate c, Uc2Engine.Event e, int v, long t) { one.add("L " + c.id + " " + e.id + " " + e.magnitude + " v" + v + "@" + t); }
            };
            List<Uc2Engine.Candidate> closed = new ArrayList<>();
            List<Long> closedAt = new ArrayList<>();
            Uc2Engine.Out oa = new Uc2Engine.Out() {
                public void candidate(Uc2Engine.Candidate c, String s, long t, Uc2Engine.Event m) { two.add(row(c, s, t, m)); }
                public void preliminary(Uc2Engine.Candidate c, long t) { two.add("P " + c.id + "@" + t + " " + c.stations); }
                public void closed(Uc2Engine.Candidate c, long t) { closed.add(c); closedAt.add(t); }
            };
            Uc2Engine.Out om = new Uc2Engine.Out() {
                public void candidate(Uc2Engine.Candidate c, String s, long t, Uc2Engine.Event m) { two.add(row(c, s, t, m)); }
                public void label(Uc2Engine.Candidate c, Uc2Engine.Event e, int v, long t) { two.add("L " + c.id + " " + e.id + " " + e.magnitude + " v" + v + "@" + t); }
            };
            long wm = T;
            int i = 0;
            while (i < in.size() || wm < Long.MAX_VALUE) {
                wm = i < in.size() ? wm + 30_000 : Long.MAX_VALUE;
                for (; i < in.size() && in.get(i).time <= wm; i++) {
                    In x = in.get(i);
                    if (x.trig != null) { both.addTrigger(x.trig); assoc.addTrigger(x.trig); }
                    else { both.addPublication(x.pub); match.addPublication(x.pub); }
                }
                both.advance(wm, ST, P, o1);
                assoc.advance(wm, ST, P, oa);
                for (int k = 0; k < closed.size(); k++) match.addClosed(closed.get(k), closedAt.get(k));
                closed.clear();
                closedAt.clear();
                match.advance(wm, ST, P, om);
            }
            Collections.sort(one);
            Collections.sort(two);
            assertTrue(one.stream().anyMatch(s -> s.contains(" MATCHED@")), "senaryoda eşleşme olmalı");
            assertEquals(one, two, "seed " + seed);
            assertEquals(0, match.lateItems, "seed " + seed);
            for (String x : one) {
                for (String st : List.of("PRELIMINARY", "DISCARDED", "MATCHED", "UNMATCHED", "REVISED")) if (x.contains(" " + st + "@")) seen.add(st);
                if (x.startsWith("L ") && !x.contains(" v1@")) seen.add("label-revision");
            }
        }
        assertEquals(java.util.Set.of("PRELIMINARY", "DISCARDED", "MATCHED", "UNMATCHED", "REVISED", "label-revision"), seen);
    }
}

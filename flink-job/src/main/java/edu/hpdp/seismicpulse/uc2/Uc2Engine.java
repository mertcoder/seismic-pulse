package edu.hpdp.seismicpulse.uc2;

import edu.hpdp.seismicpulse.common.Stations;
import edu.hpdp.seismicpulse.uc1.TriggerEvent;
import edu.hpdp.seismo.Dsp;

import java.io.Serializable;
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.HexFormat;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;
import java.util.TreeSet;

/**
 * UC2: adaylar (association) ve katalog eşleştirme (spec §4 UC2), tek bir event-time ajandasıyla.
 *
 * Bütün girdiler (TRIGGER_ON'lar, katalog yayınları) ve iç olaylar (aday penceresinin kapanması, 24 saat kontrolü)
 * zamanlarıyla ajandaya girer; {@link #advance} watermark'a kadar olanları zaman sırasıyla, aynı anda ise
 * (yayın, trigger, kapanış, 24 h kontrolü; sonra kimlik) sırasıyla işler. Flink iki girdiyi event-time sırasıyla
 * birleştirmediği için (bounded'da katalog topic'i çok önce okunur) bu sıra live ve bounded'da aynı sonucu verir.
 *
 * Association: TRIGGER_ON, ilk trigger'ı ≤ 15 s önce olan, istasyonu henüz içermeyen ve ilk istasyona ≤ 150 km olan
 * en eski açık adaya girer; yoksa yeni aday açar. 3. istasyonda PRELIMINARY, 4.'de CONFIRMED. Pencere (ilk + 15 s)
 * kapanınca: ≥ 4 istasyon PENDING_VALIDATION (eşleştirmeye girer), 3 istasyon DISCARDED, daha azı hiç yazılmaz.
 *
 * Eşleştirme (scorer'daki resmi kuralla aynı): ilk trigger origin'den 0–30 s sonra ve ilk istasyon episantra ≤ 150 km;
 * skor |Δt|/30 s + d/150 km; en düşük skordan greedy, 1-1, eşitlikte event_id sonra candidate_id. Her değişiklikte
 * (yeni aday, yeni olay, revizyon) değişen noktanın ±60 s çevresi (ve mevcut eşlerinin) yeniden eşleştirilir; değişen
 * adaylar için satır yazılır: ilk eşleşme hemen MATCHED. Daha önce eşleşmiş bir adayın eşi değişirse REVISED satırı
 * {@code revision_debounce_s} beklenip o andaki eşle tek satır yazılır (eş eskisine döndüyse hiç yazılmaz): scorer
 * aynı rütbedeki satırlar arasında zamana bakmadığı için birden çok REVISED satırı yanlış son durumu seçtirebilir.
 * İlk trigger'dan 24 h sonra hiç eşleşmemişse UNMATCHED; sonra gelen katalog olayı → MATCHED.
 *
 * İki operatöre bölünür ({@link Role}): ASSOCIATE yalnız trigger'larla (TRIG, CLOSE) adayları kurar ve PRELIMINARY,
 * CONFIRMED, DISCARDED, PENDING_VALIDATION satırlarını yazar; kapanan ≥ 4 istasyonlu adayı {@link Out#closed} ile
 * MATCH'e verir. MATCH katalog yayınlarını ve kapanmış adayları aynı ajanda kuralıyla eşleştirir. Böylece PRELIMINARY
 * (ve UC4 alarmı) yalnız dalga formu watermark'ına bağlıdır; katalog topic'i spec'teki gibi adımlı basıldığında
 * (dakikada bir heartbeat) katalogun watermark'ını beklemez. BOTH (tek motor) testlerde bölünmüş hâlle karşılaştırılır.
 *
 * Ajanda watermark'ın {@code agenda_slack_s} gerisine kadar işlenir: jitter &gt; L iken UC1, kendi istasyonuna göre
 * zamanında sayılan gecikmiş bir chunk'ın trigger'ını watermark'tan sonra yayabilir; pay bu trigger'ları sıraya sokar.
 * Yine de geç kalan girdiler {@link #lateItems}'ta sayılır (operatör metriği; beklenen 0).
 */
public class Uc2Engine implements Serializable {
    public static final int PUB = 0, TRIG = 1, CLOSE = 2, UNMATCHED_CHECK = 3, EMIT_REVISION = 4;

    public enum Role { BOTH, ASSOCIATE, MATCH }

    public Role role = Role.BOTH;

    public Uc2Engine() {}

    public Uc2Engine(Role role) {
        this.role = role;
    }

    public static class Item implements Serializable {
        public long time;
        public int kind;
        public String id;
        public TriggerEvent trigger;
        public CatalogMsg pub;
        /** MATCH rolünde CLOSE: ASSOCIATE'ten gelen kapanmış aday. */
        public Candidate cand;

        public Item() {}

        static Item of(long time, int kind, String id) {
            Item i = new Item();
            i.time = time;
            i.kind = kind;
            i.id = id;
            return i;
        }
    }

    public static class Candidate implements Serializable {
        public String id;
        public long firstMs;
        public String firstSeed;
        public ArrayList<String> stations = new ArrayList<>();
        /** stations ile aynı sırada trigger zamanları (UC4: her istasyonun kendi P penceresi). */
        public ArrayList<Long> triggerMs = new ArrayList<>();
        public boolean closed, eligible, everMatched, revisionPending;
        public String state;
        public String matchedEvent;
        /** Son MATCHED/REVISED satırındaki katalog olayı. */
        public String emittedEvent;
        /** UC4 etiketi: son yazılan (olay, büyüklük) ve sürümü. */
        public String labelEvent;
        public double labelMagnitude = Double.NaN;
        public int labelVersion;
    }

    public static class Event implements Serializable {
        public String id;
        public int version;
        public long availableMs, originMs;
        public double lat, lon, magnitude;
        public String matchedCandidate;
    }

    /** Durum değişiklikleri (append-only candidates_avro satırları). */
    public interface Out {
        void candidate(Candidate c, String state, long stateEventMs, Event matched);

        /** UC4: aday 3. istasyona ulaştı (PRELIMINARY). */
        default void preliminary(Candidate c, long eventMs) {}

        /** UC4 etiketi: adayın görünür eşi (son MATCHED/REVISED satırı) ya da onun büyüklüğü değişti. */
        default void label(Candidate c, Event e, int version, long eventMs) {}

        /** ASSOCIATE: aday ≥ 4 istasyonla kapandı (PENDING_VALIDATION); MATCH'e {@link #addClosed} ile girer. */
        default void closed(Candidate c, long closeMs) {}
    }

    public TreeMap<Long, ArrayList<Item>> agenda = new TreeMap<>();
    public TreeMap<String, Candidate> candidates = new TreeMap<>();
    public TreeMap<Long, TreeSet<String>> candidatesByTime = new TreeMap<>();
    public TreeMap<String, Event> events = new TreeMap<>();
    public TreeMap<Long, TreeSet<String>> eventsByOrigin = new TreeMap<>();
    public long processedUpTo = Long.MIN_VALUE;
    /** Watermark'ı geçtikten sonra gelen girdiler (beklenen 0); yine de işlenir. */
    public long lateItems;
    public long ignoredFarEvents, ignoredOldVersions;

    // ------------------------------------------------------------------ girdiler

    public void addTrigger(TriggerEvent t) {
        if (role == Role.MATCH) throw new IllegalStateException("MATCH rolü trigger almaz");
        if (!t.isOn()) return;
        Item i = Item.of(t.timeMs, TRIG, t.seedId + "|" + t.triggerId);
        i.trigger = t;
        add(i);
    }

    public void addPublication(CatalogMsg p) {
        if (role == Role.ASSOCIATE) throw new IllegalStateException("ASSOCIATE rolü katalog almaz");
        if (!p.isPublication()) return;
        Item i = Item.of(p.timeMs, PUB, p.eventId + "|" + String.format("%09d", p.version));
        i.pub = p;
        add(i);
    }

    /** MATCH: ASSOCIATE'in kapattığı aday, kapanış zamanında ajandaya girer (tek motordaki CLOSE ile aynı yer). */
    public void addClosed(Candidate c, long closeMs) {
        if (role != Role.MATCH) throw new IllegalStateException("addClosed yalnız MATCH rolünde");
        Item i = Item.of(closeMs, CLOSE, c.id);
        i.cand = c;
        add(i);
    }

    void add(Item i) {
        if (i.time <= processedUpTo) lateItems++;
        agenda.computeIfAbsent(i.time, k -> new ArrayList<>()).add(i);
    }

    public Long nextTime() {
        return agenda.isEmpty() ? null : agenda.firstKey();
    }

    /** Zamanı ≤ wm − pay olan her şeyi sırayla işler (girdinin sonunda, wm = MAX: hepsini). */
    public void advance(long wm, Stations stations, Uc2Params p, Out out) {
        long limit = wm == Long.MAX_VALUE ? wm : wm - p.agendaSlackMs();
        while (!agenda.isEmpty() && agenda.firstKey() <= limit) {
            Map.Entry<Long, ArrayList<Item>> e = agenda.pollFirstEntry();
            List<Item> items = e.getValue();
            items.sort(Comparator.comparingInt((Item i) -> i.kind).thenComparing(i -> i.id));
            processedUpTo = Math.max(processedUpTo, e.getKey());
            for (Item i : items) {
                switch (i.kind) {
                    case PUB -> publication(i.pub, stations, p, out);
                    case TRIG -> trigger(i.trigger, stations, p, out);
                    case CLOSE -> {
                        if (role == Role.MATCH) matchClosed(i.cand, i.time, stations, p, out);
                        else close(i.id, i.time, stations, p, out);
                    }
                    case UNMATCHED_CHECK -> unmatchedCheck(i.id, i.time, out);
                    case EMIT_REVISION -> emitRevision(i.id, i.time, out);
                    default -> throw new IllegalStateException();
                }
            }
        }
        prune(limit, p);
    }

    // ------------------------------------------------------------------ association

    void trigger(TriggerEvent t, Stations stations, Uc2Params p, Out out) {
        Stations.Station s = stations.get(t.seedId);
        for (Map.Entry<Long, TreeSet<String>> e : candidatesByTime.tailMap(t.timeMs - p.assocWindowMs(), true).entrySet()) {
            if (e.getKey() > t.timeMs) break;
            for (String id : e.getValue()) {
                Candidate c = candidates.get(id);
                if (c.closed || c.stations.contains(t.seedId)) continue;
                Stations.Station first = stations.get(c.firstSeed);
                if (Dsp.distanceKm(first.lat(), first.lon(), s.lat(), s.lon()) > p.assocRadiusKm()) continue;
                c.stations.add(t.seedId);
                c.triggerMs.add(t.timeMs);
                if (c.stations.size() == p.preliminaryAt()) {
                    emit(c, "PRELIMINARY", t.timeMs, null, out);
                    out.preliminary(c, t.timeMs);
                }
                else if (c.stations.size() == p.confirmedAt()) emit(c, "CONFIRMED", t.timeMs, null, out);
                return;
            }
        }
        Candidate c = new Candidate();
        c.id = candidateId(t.timeMs, t.seedId);
        c.firstMs = t.timeMs;
        c.firstSeed = t.seedId;
        c.stations.add(t.seedId);
        c.triggerMs.add(t.timeMs);
        candidates.put(c.id, c);
        candidatesByTime.computeIfAbsent(c.firstMs, k -> new TreeSet<>()).add(c.id);
        add(Item.of(c.firstMs + p.assocWindowMs(), CLOSE, c.id));
    }

    void close(String id, long now, Stations stations, Uc2Params p, Out out) {
        Candidate c = candidates.get(id);
        if (c == null) return;
        c.closed = true;
        if (c.stations.size() >= p.confirmedAt()) {
            c.eligible = true;
            emit(c, "PENDING_VALIDATION", now, null, out);
            if (role == Role.ASSOCIATE) {
                out.closed(c, now);
                forget(c); // association için artık gerekmez; eşleştirme MATCH'te
                return;
            }
            add(Item.of(c.firstMs + p.unmatchedAfterMs(), UNMATCHED_CHECK, c.id));
            rematch(List.of(c.firstMs), now, stations, p, out);
        } else {
            if (c.stations.size() >= p.preliminaryAt()) emit(c, "DISCARDED", now, null, out);
            forget(c);
        }
    }

    /** MATCH: tek motordaki close()'un eşleştirme yarısı (aday PENDING_VALIDATION satırını ASSOCIATE yazdı). */
    void matchClosed(Candidate c, long now, Stations stations, Uc2Params p, Out out) {
        c.closed = true;
        c.eligible = true;
        c.state = "PENDING_VALIDATION";
        candidates.put(c.id, c);
        candidatesByTime.computeIfAbsent(c.firstMs, k -> new TreeSet<>()).add(c.id);
        add(Item.of(c.firstMs + p.unmatchedAfterMs(), UNMATCHED_CHECK, c.id));
        rematch(List.of(c.firstMs), now, stations, p, out);
    }

    void unmatchedCheck(String id, long now, Out out) {
        Candidate c = candidates.get(id);
        if (c != null && c.eligible && c.matchedEvent == null && !c.everMatched) emit(c, "UNMATCHED", now, null, out);
    }

    // ------------------------------------------------------------------ katalog ve eşleştirme

    void publication(CatalogMsg m, Stations stations, Uc2Params p, Out out) {
        Event old = events.get(m.eventId);
        if (old != null && m.version <= old.version) {
            ignoredOldVersions++;
            return;
        }
        if (old == null && stations.minDistanceKm(m.lat, m.lon) > p.matchRadiusKm()) {
            ignoredFarEvents++; // hiçbir istasyonun ilk istasyon olduğu bir adayla eşleşemez
            return;
        }
        List<Long> centers = new ArrayList<>();
        Event e = old;
        if (e == null) {
            e = new Event();
            e.id = m.eventId;
            events.put(e.id, e);
        } else {
            centers.add(e.originMs);
            unindex(eventsByOrigin, e.originMs, e.id);
        }
        e.version = m.version;
        e.availableMs = m.timeMs;
        e.originMs = m.originMs;
        e.lat = m.lat;
        e.lon = m.lon;
        e.magnitude = m.magnitude;
        eventsByOrigin.computeIfAbsent(e.originMs, k -> new TreeSet<>()).add(e.id);
        centers.add(e.originMs);
        rematch(centers, m.timeMs, stations, p, out);
        // eşleşme aynı kalsa da büyüklük revize edilmiş olabilir: görünür eşi bu olay olan adayın etiketi
        if (e.matchedCandidate != null && candidates.containsKey(e.matchedCandidate)) {
            Candidate c = candidates.get(e.matchedCandidate);
            if (e.id.equals(c.emittedEvent)) label(c, m.timeMs, out);
        }
    }

    void rematch(List<Long> centers, long now, Stations stations, Uc2Params p, Out out) {
        TreeSet<String> cs = new TreeSet<>(), es = new TreeSet<>();
        long r = p.revisionWindowMs();
        for (long x : centers) {
            collect(candidatesByTime, x - r, x + r + p.matchMaxMs(), cs);
            collect(eventsByOrigin, x - r - p.matchMaxMs(), x + r, es);
        }
        cs.removeIf(id -> !candidates.get(id).eligible);
        for (String id : new ArrayList<>(cs)) {
            String m = candidates.get(id).matchedEvent;
            if (m != null) es.add(m);
        }
        for (String id : new ArrayList<>(es)) {
            String m = events.get(id).matchedCandidate;
            if (m != null) cs.add(m);
        }
        record Pair(double score, String event, String cand) {}
        List<Pair> pairs = new ArrayList<>();
        for (String cid : cs) {
            Candidate c = candidates.get(cid);
            Stations.Station first = stations.get(c.firstSeed);
            for (String eid : es) {
                Event e = events.get(eid);
                long dt = c.firstMs - e.originMs;
                if (dt < p.matchMinMs() || dt > p.matchMaxMs()) continue;
                double d = Dsp.distanceKm(first.lat(), first.lon(), e.lat, e.lon);
                if (d > p.matchRadiusKm()) continue;
                pairs.add(new Pair(dt / (double) p.matchMaxMs() + d / p.matchRadiusKm(), eid, cid));
            }
        }
        pairs.sort(Comparator.comparingDouble(Pair::score).thenComparing(Pair::event).thenComparing(Pair::cand));
        TreeMap<String, String> assign = new TreeMap<>();
        TreeSet<String> usedE = new TreeSet<>();
        for (Pair pr : pairs) {
            if (!assign.containsKey(pr.cand()) && usedE.add(pr.event())) assign.put(pr.cand(), pr.event());
        }
        TreeMap<String, String> before = new TreeMap<>();
        for (String cid : cs) before.put(cid, candidates.get(cid).matchedEvent);
        for (String cid : cs) candidates.get(cid).matchedEvent = null;
        for (String eid : es) events.get(eid).matchedCandidate = null;
        for (Map.Entry<String, String> a : assign.entrySet()) {
            candidates.get(a.getKey()).matchedEvent = a.getValue();
            events.get(a.getValue()).matchedCandidate = a.getKey();
        }
        for (String cid : cs) {
            Candidate c = candidates.get(cid);
            String was = before.get(cid), now2 = c.matchedEvent;
            if (java.util.Objects.equals(was, now2)) continue;
            if (!c.everMatched) {
                emit(c, "MATCHED", now, events.get(now2), out); // was == null, now2 != null
                c.everMatched = true;
                c.emittedEvent = now2;
                label(c, now, out);
            } else if (!c.revisionPending) {
                c.revisionPending = true;
                add(Item.of(now + p.revisionDebounceMs(), EMIT_REVISION, c.id));
            }
        }
    }

    void emitRevision(String id, long now, Out out) {
        Candidate c = candidates.get(id);
        if (c == null) return;
        c.revisionPending = false;
        if (java.util.Objects.equals(c.matchedEvent, c.emittedEvent)) return; // eski eşe döndü
        emit(c, "REVISED", now, c.matchedEvent == null ? null : events.get(c.matchedEvent), out);
        c.emittedEvent = c.matchedEvent;
        label(c, now, out);
    }

    /**
     * UC4 etiketi = görünür eşin (son MATCHED/REVISED satırı) güncel büyüklüğü. (olay, büyüklük) değişince yeni sürüm.
     * Eşini kaybeden adayın (REVISED, eş yok) etiketi geri çekilmez; son etiket kalır (raporda belirtilir).
     */
    void label(Candidate c, long now, Out out) {
        if (c.emittedEvent == null) return;
        Event e = events.get(c.emittedEvent);
        if (e == null) return;
        if (e.id.equals(c.labelEvent) && e.magnitude == c.labelMagnitude) return;
        c.labelEvent = e.id;
        c.labelMagnitude = e.magnitude;
        c.labelVersion++;
        out.label(c, e, c.labelVersion, now);
    }

    // ------------------------------------------------------------------ yardımcılar

    void emit(Candidate c, String state, long t, Event e, Out out) {
        c.state = state;
        out.candidate(c, state, t, e);
    }

    void prune(long wm, Uc2Params p) {
        if (wm == Long.MAX_VALUE) return; // girdinin sonu: son durumu sil(me)
        long limit = wm - p.retentionMs();
        while (!candidatesByTime.isEmpty() && candidatesByTime.firstKey() < limit) {
            for (String id : candidatesByTime.pollFirstEntry().getValue()) {
                Candidate c = candidates.remove(id);
                if (c != null && c.matchedEvent != null && events.containsKey(c.matchedEvent)) {
                    events.get(c.matchedEvent).matchedCandidate = null;
                }
            }
        }
        while (!eventsByOrigin.isEmpty() && eventsByOrigin.firstKey() < limit) {
            for (String id : eventsByOrigin.pollFirstEntry().getValue()) {
                Event e = events.remove(id);
                if (e != null && e.matchedCandidate != null && candidates.containsKey(e.matchedCandidate)) {
                    candidates.get(e.matchedCandidate).matchedEvent = null;
                }
            }
        }
    }

    void forget(Candidate c) {
        candidates.remove(c.id);
        unindex(candidatesByTime, c.firstMs, c.id);
    }

    static void collect(TreeMap<Long, TreeSet<String>> idx, long lo, long hi, TreeSet<String> into) {
        for (TreeSet<String> ids : idx.subMap(lo, true, hi, true).values()) into.addAll(ids);
    }

    static void unindex(TreeMap<Long, TreeSet<String>> idx, long t, String id) {
        TreeSet<String> s = idx.get(t);
        if (s != null && s.remove(id) && s.isEmpty()) idx.remove(t);
    }

    /** candidate_id = hash(ilk trigger zamanı, ilk istasyon): replay aynı kimlikleri verir. */
    public static String candidateId(long firstMs, String firstSeed) {
        try {
            byte[] h = MessageDigest.getInstance("SHA-1")
                    .digest((firstMs + "|" + firstSeed).getBytes(StandardCharsets.UTF_8));
            return HexFormat.of().formatHex(h, 0, 8);
        } catch (NoSuchAlgorithmException e) {
            throw new IllegalStateException(e);
        }
    }
}

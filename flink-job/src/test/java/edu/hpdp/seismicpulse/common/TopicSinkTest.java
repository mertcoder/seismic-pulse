package edu.hpdp.seismicpulse.common;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.apache.avro.generic.GenericData;
import org.junit.jupiter.api.Test;

import java.util.List;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

/** Türetilmiş topic'lerin JSON'u: düz alanlar, null'lar, map/dizi, NaN, partition sabitleri. */
class TopicSinkTest {
    @Test
    void predictionAndCandidateJson() throws Exception {
        ObjectMapper om = new ObjectMapper();
        GenericData.Record p = Contract.record(Contract.PREDICTIONS);
        p.put("run_id", "r1"); p.put("entity_id", "c1"); p.put("features", Map.of("mean_log_pd", -3.1, "mean_tauc", Double.NaN));
        p.put("prediction", 4.7); p.put("alerted", true); p.put("is_warmup", false); p.put("event_ms", 1_562_383_194_000L);
        p.put("emitted_wall_ms", 9L);
        JsonNode j = om.readTree(new TopicSink.Json(Map.of("model_name", "eew_magnitude", "model_version", "v1")).serialize(p));
        assertEquals("c1", j.get("entity_id").asText());
        assertEquals(4.7, j.get("prediction").asDouble());
        assertTrue(j.get("alerted").asBoolean());
        assertTrue(j.get("baseline").isNull());
        assertEquals(-3.1, j.get("features").get("mean_log_pd").asDouble());
        assertEquals("NaN", j.get("features").get("mean_tauc").asText());
        assertEquals("eew_magnitude", j.get("model_name").asText());
        assertEquals("v1", j.get("model_version").asText());

        GenericData.Record c = Contract.record(Contract.CANDIDATES);
        c.put("run_id", "r1"); c.put("candidate_id", "c1"); c.put("state", "PRELIMINARY");
        c.put("first_trigger_event_ms", 1L); c.put("stations", List.of("CI.CLC..HHZ", "CI.SRT..HHZ", "CI.SLA..HHZ"));
        c.put("state_event_ms", 2L);
        JsonNode k = om.readTree(new TopicSink.Json(Map.of("rule_version", "v1")).serialize(c));
        assertEquals(3, k.get("stations").size());
        assertEquals("CI.SRT..HHZ", k.get("stations").get(1).asText());
        assertTrue(k.get("catalog_event_id").isNull());
        assertFalse(k.has("model_name"));
    }

    @Test
    void liveWritesTopicsBoundedDoesNot() {
        assertTrue(RunConfig.parse(new String[]{"--mode", "live", "--run-id", "x"}).topics);
        assertFalse(RunConfig.parse(new String[]{"--mode", "bounded", "--run-id", "x"}).topics);
        assertTrue(RunConfig.parse(new String[]{"--mode", "bounded", "--run-id", "x", "--topics", "true"}).topics);
    }
}

package edu.hpdp.seismicpulse.common;

import com.fasterxml.jackson.databind.ObjectMapper;
import org.apache.avro.Schema;
import org.apache.avro.generic.GenericRecord;
import org.apache.flink.api.common.serialization.SerializationSchema;
import org.apache.flink.connector.base.DeliveryGuarantee;
import org.apache.flink.connector.kafka.sink.KafkaRecordSerializationSchema;
import org.apache.flink.connector.kafka.sink.KafkaSink;
import org.apache.flink.streaming.api.datastream.DataStream;

import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Collection;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;

/**
 * Türetilmiş Kafka topic'leri (spec §3 diyagramı, §5 "the live run … writing Avro and Kafka topics"): live koşu
 * trigger'ları, adayları ve tahminleri (UC4 alarmları dahil) HDFS'e ek olarak bir topic'e de yazar.
 *
 * Neden: HDFS dosyaları checkpoint'te görünür olur (live'da 60 s); bir alarmın beklemesi anlamsız. Topic'e kayıt
 * üretildiği anda gider; demo'da trigger ve adayların gelişi {@code kafka-console-consumer} ile izlenir.
 *
 * Değer: sözleşme satırının düz JSON'u + sabit alanlar (ör. rule_version, model_name, model_version; dosyada bunlar
 * partition dizinindedir). Anahtar: deterministik kimlik (seed_id, candidate_id, entity_id).
 * Garanti AT_LEAST_ONCE: kayıt hemen yazılır (gecikme düşük), bir çöküşten sonra son checkpoint'ten beri yazılanlar
 * tekrar gelebilir; tüketici anahtar + zaman alanıyla tekilleştirir. Sözleşme tabloları (FileSink) exactly-once kalır.
 * Bounded koşu topic yazmaz (spec §5: bounded Parquet yazar); {@code --topics true|false} ile değişir.
 */
public final class TopicSink {
    public static final String TRIGGERS = "seis.triggers", CANDIDATES = "seis.candidates", PREDICTIONS = "seis.predictions";

    private TopicSink() {}

    public static void write(DataStream<GenericRecord> records, RunConfig cfg, String topic, String keyField,
                             Map<String, String> constants) {
        if (!cfg.topics) return;
        Map<String, String> extra = new TreeMap<>(constants);
        KafkaSink<GenericRecord> sink = KafkaSink.<GenericRecord>builder()
                .setBootstrapServers(cfg.bootstrap)
                .setDeliveryGuarantee(DeliveryGuarantee.AT_LEAST_ONCE)
                .setRecordSerializer(KafkaRecordSerializationSchema.<GenericRecord>builder()
                        .setTopic(topic)
                        .setKeySerializationSchema((SerializationSchema<GenericRecord>) r ->
                                String.valueOf(r.get(keyField)).getBytes(StandardCharsets.UTF_8))
                        .setValueSerializationSchema(new Json(extra))
                        .build())
                .build();
        String uid = topic + "-" + String.join("-", extra.values());
        records.sinkTo(sink).name(uid + "-topic").uid(uid + "-topic");
    }

    /** GenericRecord → düz JSON (Avro'nun JSON kodlamasındaki {"string": …} birlik sarmalayıcıları olmadan). */
    static final class Json implements SerializationSchema<GenericRecord> {
        private final Map<String, String> extra;
        private transient ObjectMapper mapper;

        Json(Map<String, String> extra) {
            this.extra = extra;
        }

        @Override
        public byte[] serialize(GenericRecord r) {
            if (mapper == null) mapper = new ObjectMapper(); // NaN/Infinity varsayılan olarak "NaN" dizgisi yazılır
            try {
                Map<String, Object> m = toMap(r);
                m.putAll(extra);
                return mapper.writeValueAsBytes(m);
            } catch (Exception e) {
                throw new IllegalStateException(e);
            }
        }
    }

    static Map<String, Object> toMap(GenericRecord r) {
        Map<String, Object> m = new LinkedHashMap<>();
        for (Schema.Field f : r.getSchema().getFields()) m.put(f.name(), plain(r.get(f.name())));
        return m;
    }

    static Object plain(Object v) {
        if (v == null || v instanceof Number || v instanceof Boolean) return v;
        if (v instanceof CharSequence) return v.toString();
        if (v instanceof GenericRecord g) return toMap(g);
        if (v instanceof Map<?, ?> mm) {
            Map<String, Object> out = new TreeMap<>();
            mm.forEach((k, x) -> out.put(k.toString(), plain(x)));
            return out;
        }
        if (v instanceof Collection<?> c) {
            List<Object> out = new ArrayList<>(c.size());
            for (Object x : c) out.add(plain(x));
            return out;
        }
        if (v instanceof ByteBuffer) return null;
        return v.toString(); // enum sembolleri vb.
    }
}

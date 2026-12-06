package edu.hpdp.seismicpulse.common;

import org.apache.avro.Schema;
import org.junit.jupiter.api.Test;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Teslim paketi için Avro şemaları (spec §8.2 "Avro schemas"): repo kökünde contract/avro/*.avsc, koddaki şemalarla
 * (common/Contract, ExperimentRuns) birebir aynı kalır. Kod değişince dosyaları yenilemek için:
 * {@code mvn test -Dtest=SchemaFilesTest -Dcontract.write=true}
 */
class SchemaFilesTest {
    static final Path DIR = Path.of("..", "contract", "avro").toAbsolutePath().normalize();

    static Map<String, Schema> schemas() {
        Map<String, Schema> m = new LinkedHashMap<>();
        for (String t : List.of(Contract.TRIGGERS, Contract.CANDIDATES, Contract.STATION_HEALTH, Contract.PREDICTIONS,
                Contract.REGION_PROFILES, Contract.LATE_CHUNKS, Contract.LABELS, Contract.EVALUATION, Contract.UC4_FEATURES)) {
            m.put(t, Contract.avro(t));                                 // live (Avro)
            m.put(t + ".parquet", Contract.parquet(t));                 // bounded (Parquet; TIMESTAMP ikizleri)
        }
        m.put(ExperimentRuns.TABLE + ".parquet", ExperimentRuns.SCHEMA);
        return m;
    }

    @Test
    void filesMatchCode() throws IOException {
        boolean write = Boolean.getBoolean("contract.write");
        if (write) Files.createDirectories(DIR);
        for (Map.Entry<String, Schema> e : schemas().entrySet()) {
            Path f = DIR.resolve(e.getKey() + ".avsc");
            if (write) Files.writeString(f, e.getValue().toString(true) + "\n");
            assertTrue(Files.exists(f), f + " yok: mvn test -Dtest=SchemaFilesTest -Dcontract.write=true");
            assertEquals(e.getValue(), new Schema.Parser().parse(f.toFile()), f + " koddaki şemadan farklı");
        }
    }
}

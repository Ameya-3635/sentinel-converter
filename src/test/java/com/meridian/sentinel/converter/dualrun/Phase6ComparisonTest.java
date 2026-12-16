package com.meridian.sentinel.converter.dualrun;

import com.meridian.sentinel.contract.model.WorkflowCode;
import com.meridian.sentinel.converter.config.ConverterProperties;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.Statement;
import java.time.OffsetDateTime;
import java.util.LinkedHashMap;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class Phase6ComparisonTest {

    @Test
    void initialOfflineStateProducesTwentySevenManifestRows() throws Exception {
        StateReader reader = new StateReader();
        Map<String, StateRow> kafkaState = reader.readCsv(
                Path.of("data/expected/expected_final_state_initial.csv"));
        Map<String, StateRow> legacyState = reader.readCsv(
                Path.of("data/expected/expected_final_state_initial.csv"));
        legacyState = new LinkedHashMap<>(legacyState);
        for (String key : legacyState.keySet()) {
            if (!kafkaState.containsKey(key)) {
                throw new AssertionError("Fixture setup error");
            }
        }
        Map<String, StateRow> derivedLegacy = derivedLegacyState();
        ComparisonResult result = new DualRunComparator()
                .compare(derivedLegacy, kafkaState);

        assertThat(result.differences()).hasSize(27);
        assertThat(result.differences()).allSatisfy(row ->
                assertThat(row.reason())
                        .isEqualTo("rejected or waiting in the Hospital"));

        ManifestDiffResult diff = new ManifestDiff().compare(
                Path.of("data/expected/expected_dual_run_differences.csv"),
                result);
        assertThat(diff.resultLine())
                .isEqualTo("27 expected, 27 actual, 0 missing, 0 unexpected");
        assertThat(diff.matches()).isTrue();
    }

    @Test
    void afterHospitalStateLeavesOnlyTf45991804() throws Exception {
        Map<String, StateRow> kafkaState = new StateReader().readCsv(
                Path.of("data/expected/expected_final_state_after_hospital.csv"));
        Map<String, StateRow> legacyState = derivedLegacyState();

        ComparisonResult result = new DualRunComparator()
                .compare(legacyState, kafkaState);

        assertThat(result.differences()).singleElement()
                .satisfies(row -> {
                    assertThat(row.eventKey()).isEqualTo("TF-45991804");
                    assertThat(row.reason())
                            .isEqualTo("rejected or waiting in the Hospital");
                });
    }

    @Test
    void statusTimestampClosedAndKafkaOnlyMismatchesAreDistinct() {
        OffsetDateTime timestamp = OffsetDateTime.parse("2026-11-04T10:00:00Z");
        StateRow legacyStatus = row("TF-X", "OPEN", true, timestamp);
        StateRow kafkaStatus = row("TF-X", "JUSTIFIED", true, timestamp);
        StateRow legacyTime = row("TF-TIME", "OPEN", true, timestamp);
        StateRow kafkaTime = row("TF-TIME", "OPEN", true, timestamp.minusSeconds(1));
        StateRow legacyClosed = row("TF-CLOSED", "OPEN", false, timestamp);
        StateRow kafkaClosed = row("TF-CLOSED", "OPEN", true, timestamp);

        Map<String, StateRow> legacy = Map.of(
                "TF-X", legacyStatus,
                "TF-TIME", legacyTime,
                "TF-CLOSED", legacyClosed);
        Map<String, StateRow> kafka = Map.of(
                "TF-X", kafkaStatus,
                "TF-TIME", kafkaTime,
                "TF-CLOSED", kafkaClosed,
                "TF-EXTRA", row("TF-EXTRA", "OPEN", false, timestamp));

        ComparisonResult result = new DualRunComparator().compare(legacy, kafka);

        assertThat(result.differences()).extracting(DifferenceRow::reason)
                .containsExactlyInAnyOrder(
                        "STATUS_MISMATCH",
                        "LAST_MODIFIED_MISMATCH",
                        "CLOSED_MISMATCH",
                        "KAFKA_ONLY");
    }

    @Test
    void h2JdbcReaderReadsTwoSchemasAndMissingViewReturnsUsageError() throws Exception {
        String url = "jdbc:h2:mem:phase6-" + java.util.UUID.randomUUID()
                + ";MODE=PostgreSQL;DATABASE_TO_LOWER=TRUE";
        try (Connection connection = DriverManager.getConnection(url);
             Statement statement = connection.createStatement()) {
            statement.execute("CREATE SCHEMA \"sentinel\"");
            statement.execute("CREATE SCHEMA \"sentinel_dual\"");
            statement.execute("CREATE TABLE \"sentinel\".\"V_STATE_EXPORT\" "
                    + "(\"eventKey\" VARCHAR, \"workflowCode\" VARCHAR, "
                    + "\"status\" VARCHAR, \"closed\" VARCHAR, "
                    + "\"versions\" INT, \"lastModified\" VARCHAR)");
            statement.execute("CREATE TABLE \"sentinel_dual\".\"V_STATE_EXPORT\" "
                    + "(\"eventKey\" VARCHAR, \"workflowCode\" VARCHAR, "
                    + "\"status\" VARCHAR, \"closed\" VARCHAR, "
                    + "\"versions\" INT, \"lastModified\" VARCHAR)");
            statement.execute("INSERT INTO \"sentinel\".\"V_STATE_EXPORT\" "
                    + "VALUES ('TF-X','TRADE_AMEND','OPEN','True',1,"
                    + "'2026-11-04T10:00:00Z')");
            statement.execute("INSERT INTO \"sentinel_dual\".\"V_STATE_EXPORT\" "
                    + "VALUES ('TF-X','TRADE_AMEND','JUSTIFIED','True',2,"
                    + "'2026-11-04T10:00:00Z')");

            StateReader reader = new StateReader();
            Map<String, StateRow> kafka = reader.readJdbc(
                    url, "", "", "sentinel");
            Map<String, StateRow> dual = reader.readJdbc(
                    url, "", "", "sentinel_dual");
            ComparisonResult result = new DualRunComparator().compare(kafka, dual);

            assertThat(result.differences()).singleElement()
                    .extracting(DifferenceRow::reason)
                    .isEqualTo("STATUS_MISMATCH");
        }

        StateReader reader = new StateReader();
        assertThatThrownBy(() -> reader.readJdbc(
                url, "", "", "missing"))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("missing")
                .hasMessageContaining("V_STATE_EXPORT");
    }

    @Test
    void crlfCsvAndManifestSetComparisonAcceptInitial(@TempDir Path temp) throws Exception {
        Path kafkaState = temp.resolve("kafka.csv");
        Files.writeString(kafkaState,
                "eventKey,workflowCode,status,closed,versions,lastModified\r\n"
                        + "TF-X,TRADE_AMEND,OPEN,False,1,2026-11-04T10:00:00Z\r\n",
                StandardCharsets.UTF_8);
        Map<String, StateRow> state = new StateReader().readCsv(kafkaState);
        assertThat(state).containsKey("TF-X");

        ConverterProperties properties = new ConverterProperties();
        properties.getCompare().setManifest(temp.resolve("manifest.csv"));
        Files.writeString(properties.getCompare().getManifest(),
                "eventKey,workflowCode,legacyStatus,kafkaStatus,reason\r\n"
                        + "TF-X,TRADE_AMEND,OPEN,(missing),"
                        + "rejected or waiting in the Hospital\r\n",
                StandardCharsets.UTF_8);
        ComparisonResult actual = new ComparisonResult(java.util.List.of(
                new DifferenceRow(
                        "TF-X",
                        WorkflowCode.TRADE_AMEND,
                        "OPEN",
                        "(missing)",
                        "rejected or waiting in the Hospital")));
        ManifestDiffResult diff = new ManifestDiff().compare(
                properties.getCompare().getManifest(), actual);
        assertThat(diff.matches()).isTrue();
    }

    private Map<String, StateRow> derivedLegacyState() throws Exception {
        Map<String, StateRow> result = new LinkedHashMap<>();
        ConverterProperties properties = new ConverterProperties();
        properties.setLegacyDir(Path.of("data/legacy"));
        new com.meridian.sentinel.converter.conversion.ConversionPipeline(properties)
                .deriveFinalStates()
                .forEach(state -> result.put(
                        state.eventKey(),
                        new StateRow(
                                state.eventKey(),
                                state.workflowCode(),
                                state.status(),
                                state.closed(),
                                state.versions(),
                                state.lastModified())));
        return result;
    }

    private StateRow row(
            String key,
            String status,
            boolean closed,
            OffsetDateTime timestamp) {
        return new StateRow(
                key,
                WorkflowCode.TRADE_AMEND,
                status,
                closed,
                1,
                timestamp);
    }
}

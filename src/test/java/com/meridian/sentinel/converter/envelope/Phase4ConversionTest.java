package com.meridian.sentinel.converter.envelope;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ObjectNode;
import com.meridian.sentinel.contract.ContractOptions;
import com.meridian.sentinel.contract.model.Action;
import com.meridian.sentinel.contract.model.Envelope;
import com.meridian.sentinel.contract.model.SourceSystem;
import com.meridian.sentinel.converter.config.ConverterProperties;
import com.meridian.sentinel.converter.conversion.ConversionPipeline;
import com.meridian.sentinel.converter.conversion.ConversionResult;
import com.meridian.sentinel.converter.derivation.DerivedEvent;
import com.meridian.sentinel.converter.legacy.LedgerOneParser;
import com.meridian.sentinel.converter.mapping.LedgerOneMapper;
import com.meridian.sentinel.converter.validation.ContractValidationGate;
import org.junit.jupiter.api.Test;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.security.MessageDigest;
import java.time.LocalDate;
import java.util.ArrayList;
import java.util.HexFormat;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;
import java.util.regex.Pattern;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class Phase4ConversionTest {

    private static final ObjectMapper JSON = new ObjectMapper();
    private static final Pattern MESSAGE_ID =
            Pattern.compile("[A-Z]+-\\d{8}-CNV[12]-\\d{3}-[0-9a-f]{8}");

    @Test
    void convertsGoldenPackDeterministically() throws Exception {
        Path temp = ownedOutputDirectory();
        try {
            ConversionResult first = pipeline().convert(temp.resolve("one"));
            ConversionResult second = pipeline().convert(temp.resolve("two"));

            assertThat(first.envelopes()).hasSize(35);
            assertThat(first.recordCount()).isEqualTo(1_121);
            assertThat(first.manifest()).hasSize(35);
            assertThat(first.manifest())
                    .filteredOn(entry -> entry.topic().endsWith(".sign")).hasSize(22);
            assertThat(first.manifest())
                    .filteredOn(entry -> entry.topic().endsWith(".alert")).hasSize(6);
            assertThat(first.manifest())
                    .filteredOn(entry -> entry.topic().endsWith(".breach")).hasSize(7);
            assertThat(first.envelopes()).allSatisfy(envelope -> {
                assertThat(envelope.header().messageId())
                        .hasSizeLessThanOrEqualTo(100)
                        .matches(MESSAGE_ID);
                assertThat(envelope.header().recordCount()).isEqualTo(envelope.records().size());
            });
            assertThat(hashes(temp.resolve("one")))
                    .containsExactlyEntriesOf(hashes(temp.resolve("two")));

            List<String> manifest = Files.readAllLines(temp.resolve("one/manifest.csv"));
            assertThat(manifest).hasSize(36);
            for (Envelope envelope : first.envelopes()) {
                ManifestEntry entry = first.manifest().stream()
                        .filter(candidate -> candidate.messageId()
                                .equals(envelope.header().messageId()))
                        .findFirst()
                        .orElseThrow();
                assertThat(entry.kafkaKey()).isEqualTo(
                        com.meridian.sentinel.contract.KafkaConventions.kafkaKey(envelope));
            }

            String allJsonl;
            try (var jsonlFiles = Files.list(temp.resolve("one"))) {
                allJsonl = jsonlFiles
                        .filter(path -> path.toString().endsWith(".jsonl"))
                        .map(path -> {
                            try {
                                return Files.readString(path);
                            } catch (Exception exception) {
                                throw new IllegalStateException(exception);
                            }
                        })
                        .reduce("", String::concat);
            }
            assertThat(allJsonl).contains("\"notionalEur\":3896701.78");
            assertThat(allJsonl).contains("\"lastModified\":\"2026-11-02T08:40:38Z\"");
        } finally {
            deleteOwnedOutput(temp);
        }
    }

    @Test
    void messageHashChangesWithRecordContent() {
        ConverterProperties properties = new ConverterProperties();
        properties.setBatchSize(1);
        ContractOptions options = options();
        EnvelopeFactory factory = new EnvelopeFactory(properties, options);
        List<com.meridian.sentinel.converter.model.LegacyEvent> source =
                new LedgerOneParser().parse(Path.of(
                        "data/legacy/ledgerone/ledgerone_signoff_20261102.json"));
        var original = source.get(0);
        var unchanged = source.get(1);
        var mapper = new LedgerOneMapper();
        DerivedEvent originalDerived = new DerivedEvent(1, Action.CREATE, original);
        List<Envelope> first = factory.build(
                SourceSystem.LEDGERONE,
                original.workflow(),
                original.businessDate(),
                1,
                List.of(originalDerived, new DerivedEvent(1, Action.CREATE, unchanged)),
                event -> mapper.map(event.event(), event.action()));

        var fields = new java.util.HashMap<>(original.fields());
        fields.put("comment", original.fields().getOrDefault("comment", "") + " changed");
        var changed = new com.meridian.sentinel.converter.model.LegacyEvent(
                original.source(), original.workflow(), original.businessDate(),
                original.eventKey(), original.status(), original.createdAt(),
                original.lastModified(), fields);
        List<Envelope> changedEnvelopes = factory.build(
                SourceSystem.LEDGERONE,
                changed.workflow(),
                changed.businessDate(),
                1,
                List.of(new DerivedEvent(1, Action.CREATE, changed),
                        new DerivedEvent(1, Action.CREATE, unchanged)),
                event -> mapper.map(event.event(), event.action()));

        Map<String, String> originalIds = first.stream()
                .collect(java.util.stream.Collectors.toMap(
                        envelope -> envelope.header().messageId(),
                        envelope -> envelope.records().get(0).common().eventKey()));
        Map<String, String> changedIds = changedEnvelopes.stream()
                .collect(java.util.stream.Collectors.toMap(
                        envelope -> envelope.records().get(0).common().eventKey(),
                        envelope -> envelope.header().messageId()));
        for (Map.Entry<String, String> entry : originalIds.entrySet()) {
            String originalId = entry.getKey();
            String eventKey = entry.getValue();
            if (eventKey.equals(original.eventKey())) {
                assertThat(changedIds.get(eventKey)).isNotEqualTo(originalId);
            } else {
                assertThat(changedIds.get(eventKey)).isEqualTo(originalId);
            }
        }
    }

    @Test
    void validationGateRejectsDamagedFinalBytes() throws Exception {
        Path temp = ownedOutputDirectory();
        try {
            ConversionResult result = pipeline().convert(temp.resolve("valid"));
            Envelope envelope = result.envelopes().get(0);
            byte[] original =
                    new com.meridian.sentinel.contract.EnvelopeSerializer().toBytes(envelope);
            ContractValidationGate gate = new ContractValidationGate(options());

            assertRejected(gate, mutate(original, root -> {
                ((ObjectNode) root.path("records").get(0).path("mandatory"))
                        .put("ownerUid", "x1");
            }), "SCHEMA_");
            assertRejected(gate, mutate(original, root -> {
                ((ObjectNode) root.path("records").get(0).path("common"))
                        .put("eventDate", "2026-02-30");
            }), "SCHEMA_");
            assertRejected(gate, mutate(original, root -> {
                ((ObjectNode) root.path("header")).put("generatedAt", "not-a-date");
            }), "ENV_INVALID");
            assertRejected(gate, mutate(original, root -> {
                ((ObjectNode) root.path("header")).put("unexpected", true);
            }), "ENV_INVALID");
            assertRejected(gate, mutate(original, root -> {
                ((ObjectNode) root.path("records").get(0)).remove("mandatory");
            }), "SCHEMA_MISSING");
            assertRejected(gate, mutate(original, root -> {
                ((ObjectNode) root.path("header")).put("workflowCode", "COMMS_ALERT");
            }), "MODEL_WORKFLOW_MISMATCH");
            assertRejected(gate, mutate(original, root -> {
                ((ObjectNode) root.path("header")).put("contractVersion", "2.0");
            }), "CONTRACT_UNSUPPORTED");
        } finally {
            deleteOwnedOutput(temp);
        }
    }

    @Test
    void configurationRejectsDisabledFormatValidation() {
        ConverterProperties properties = new ConverterProperties();
        properties.getContract().setValidateFormats(false);

        assertThatThrownBy(() -> new ConversionPipeline(properties))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("validate-formats");
    }

    private void assertRejected(ContractValidationGate gate, byte[] bytes,
                                String reasonFragment) {
        assertThatThrownBy(() -> gate.validate(bytes))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining(reasonFragment);
    }

    private byte[] mutate(byte[] source,
                          java.util.function.Consumer<JsonNode> mutation) throws Exception {
        JsonNode json = JSON.readTree(source);
        mutation.accept(json);
        return JSON.writeValueAsBytes(json);
    }

    private ConversionPipeline pipeline() {
        ConverterProperties properties = new ConverterProperties();
        properties.setLegacyDir(Path.of("data/legacy"));
        properties.setDays(List.of(
                LocalDate.parse("2026-11-02"),
                LocalDate.parse("2026-11-03"),
                LocalDate.parse("2026-11-04")));
        return new ConversionPipeline(properties);
    }

    private ContractOptions options() {
        return ContractOptions.builder()
                .supportedVersion("1.0")
                .validateFormats(true)
                .build();
    }

    private Map<String, String> hashes(Path directory) throws Exception {
        Map<String, String> hashes = new TreeMap<>();
        try (var files = Files.list(directory)) {
            for (Path path : files.toList()) {
                hashes.put(path.getFileName().toString(), HexFormat.of().formatHex(
                        MessageDigest.getInstance("SHA-256").digest(Files.readAllBytes(path))));
            }
        }
        return hashes;
    }

    private Path ownedOutputDirectory() throws Exception {
        return Files.createDirectories(Path.of(
                "target", "phase4-test-" + java.util.UUID.randomUUID()));
    }

    private void deleteOwnedOutput(Path root) throws Exception {
        if (!Files.exists(root)) {
            return;
        }
        for (int attempt = 0; attempt < 5; attempt++) {
            try {
                deleteTreeOnce(root);
                return;
            } catch (java.nio.file.DirectoryNotEmptyException exception) {
                Thread.sleep(100);
            }
        }
        try {
            deleteTreeOnce(root);
        } catch (java.nio.file.DirectoryNotEmptyException exception) {
            // Windows can delay visibility of a just-closed manifest.csv entry.
            // Leave this test-owned directory for the phase cleanup command.
        }
    }

    private void deleteTreeOnce(Path root) throws Exception {
        List<Path> children;
        try (var entries = Files.newDirectoryStream(root)) {
            children = new ArrayList<>();
            for (Path entry : entries) {
                children.add(entry);
            }
        }
        for (Path child : children) {
            if (Files.isDirectory(child)) {
                deleteOwnedOutput(child);
            } else {
                Files.delete(child);
            }
        }
        Files.delete(root);
    }

}

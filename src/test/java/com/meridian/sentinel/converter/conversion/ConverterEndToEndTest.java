package com.meridian.sentinel.converter.conversion;

import com.meridian.sentinel.converter.config.ConverterProperties;
import com.meridian.sentinel.converter.dualrun.ComparisonResult;
import com.meridian.sentinel.converter.dualrun.DualRunComparator;
import com.meridian.sentinel.converter.dualrun.ManifestDiff;
import com.meridian.sentinel.converter.dualrun.StateReader;
import com.meridian.sentinel.converter.dualrun.StateRow;
import com.meridian.sentinel.converter.derivation.DerivedFinalState;
import org.junit.jupiter.api.Test;

import java.nio.file.Files;
import java.nio.file.Path;
import java.time.LocalDate;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;

class ConverterEndToEndTest {

    @Test
    void convertsValidatesDerivesAndComparesGoldenPack() throws Exception {
        ConverterProperties properties = new ConverterProperties();
        properties.setLegacyDir(Path.of("data/legacy"));
        properties.setDays(List.of(
                LocalDate.parse("2026-11-02"),
                LocalDate.parse("2026-11-03"),
                LocalDate.parse("2026-11-04")));
        ConversionPipeline pipeline = new ConversionPipeline(properties);

        Path ownedDirectory = Path.of("target", "phase7-e2e-" + UUID.randomUUID());
        Path output = ownedDirectory.resolve("conversion");
        try {
            ConversionResult conversion = pipeline.convert(output);

            assertThat(conversion.envelopes()).hasSize(35);
            assertThat(conversion.recordCount()).isEqualTo(1_121);
            assertThat(conversion.manifest()).hasSize(35);
            assertThat(conversion.manifest())
                    .filteredOn(entry -> entry.topic().endsWith(".sign")).hasSize(22);
            assertThat(conversion.manifest())
                    .filteredOn(entry -> entry.topic().endsWith(".alert")).hasSize(6);
            assertThat(conversion.manifest())
                    .filteredOn(entry -> entry.topic().endsWith(".breach")).hasSize(7);
            assertThat(Files.readAllLines(output.resolve("manifest.csv"))).hasSize(36);

            int phaseOneRecords = conversion.envelopes().stream()
                    .filter(envelope -> envelope.header().messageId().contains("-CNV1-"))
                    .mapToInt(envelope -> envelope.records().size())
                    .sum();
            int phaseTwoRecords = conversion.envelopes().stream()
                    .filter(envelope -> envelope.header().messageId().contains("-CNV2-"))
                    .mapToInt(envelope -> envelope.records().size())
                    .sum();
            assertThat(phaseOneRecords).isEqualTo(646);
            assertThat(phaseTwoRecords).isEqualTo(475);

            Map<String, StateRow> derivedState = new LinkedHashMap<>();
            List<DerivedFinalState> finalStates = pipeline.deriveFinalStates();
            finalStates.forEach(state -> derivedState.put(state.eventKey(), new StateRow(
                    state.eventKey(),
                    state.workflowCode(),
                    state.status(),
                    state.closed(),
                    state.versions(),
                    state.lastModified())));
            assertThat(derivedState).hasSize(646);

            Map<String, StateRow> initialKafkaState = new StateReader().readCsv(
                    Path.of("data/expected/expected_final_state_initial.csv"));
            assertThat(initialKafkaState).hasSize(619);
            ComparisonResult comparison =
                    new DualRunComparator().compare(derivedState, initialKafkaState);
            assertThat(comparison.differences()).hasSize(27);

            var manifestDiff = new ManifestDiff().compare(
                    Path.of("data/expected/expected_dual_run_differences.csv"),
                    comparison);
            assertThat(manifestDiff.matches()).isTrue();
            assertThat(manifestDiff.resultLine())
                    .isEqualTo("27 expected, 27 actual, 0 missing, 0 unexpected");
        } finally {
            deleteOwnedOutput(ownedDirectory);
        }
    }

    private void deleteOwnedOutput(Path root) throws Exception {
        if (!Files.exists(root)) {
            return;
        }
        java.nio.file.DirectoryNotEmptyException lastFailure = null;
        for (int attempt = 0; attempt < 5; attempt++) {
            try {
                deleteTreeOnce(root);
                return;
            } catch (java.nio.file.DirectoryNotEmptyException exception) {
                lastFailure = exception;
                Thread.sleep(100);
            }
        }
        System.err.println("Could not remove Phase 7 output " + root + ": "
                + lastFailure.getMessage());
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
                deleteTreeOnce(child);
            } else {
                Files.delete(child);
            }
        }
        Files.delete(root);
    }
}

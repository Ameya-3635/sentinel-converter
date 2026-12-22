package com.meridian.sentinel.converter.cli;

import com.meridian.sentinel.converter.config.ConverterProperties;
import com.meridian.sentinel.converter.publish.PublishMessageReader;
import org.junit.jupiter.api.Test;

import java.io.ByteArrayOutputStream;
import java.io.PrintStream;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;

class Phase5CommandTest {

    @Test
    void missingLegacyDirectoryReturnsUsageExitCodeAndNamesTheSetting() {
        ConverterProperties properties = new ConverterProperties();
        properties.setLegacyDir(Path.of("target", "missing-phase5-legacy-directory"));
        ConverterCommand command = new ConverterCommand(properties);
        ByteArrayOutputStream error = new ByteArrayOutputStream();
        PrintStream originalError = System.err;
        try {
            System.setErr(new PrintStream(error, true, StandardCharsets.UTF_8));

            command.run("convert");

            assertThat(command.getExitCode()).isEqualTo(2);
            assertThat(error.toString(StandardCharsets.UTF_8))
                    .contains("converter.legacy-dir");
        } finally {
            System.setErr(originalError);
        }
    }

    @Test
    void compareCommandClearlyReportsItsPhaseSixBoundary() throws Exception {
        Path output = Files.createDirectories(Path.of(
                "target", "phase6-cli-test-" + java.util.UUID.randomUUID()));
        ConverterProperties properties = new ConverterProperties();
        properties.setOutputDir(output);
        properties.setLegacyDir(Path.of("data", "legacy"));
        ConverterCommand command = new ConverterCommand(properties);
        ByteArrayOutputStream error = new ByteArrayOutputStream();
        PrintStream originalError = System.err;
        try {
            System.setErr(new PrintStream(error, true, StandardCharsets.UTF_8));

            command.run("compare");

            assertThat(command.getExitCode()).isZero();
            assertThat(error.toString(StandardCharsets.UTF_8)).isEmpty();
            assertThat(output.resolve("dual_run_differences.csv")).exists();
            assertThat(output.resolve("dual_run_summary.txt")).exists();
        } finally {
            System.setErr(originalError);
            deleteOwnedOutput(output);
        }
    }

    @Test
    void convertCommandOutputCanBeLoadedForPublishing() throws Exception {
        Path output = Files.createDirectories(Path.of(
                "target", "phase5-cli-test-" + java.util.UUID.randomUUID()));
        try {
            ConverterProperties properties = new ConverterProperties();
            properties.setLegacyDir(Path.of("data", "legacy"));
            properties.setOutputDir(output);
            ConverterCommand command = new ConverterCommand(properties);

            command.run("convert");

            assertThat(command.getExitCode()).isZero();
            var messages = new PublishMessageReader().read(output, properties);
            assertThat(messages).hasSize(35).allSatisfy(message -> {
                assertThat(message.metadata().topic()).startsWith("sentinel.feed.");
                assertThat(message.payload()).isNotEmpty();
            });
            assertThat(messages.stream()
                    .mapToInt(message -> message.metadata().recordCount()).sum())
                    .isEqualTo(1_121);
        } finally {
            deleteOwnedOutput(output);
        }
    }

    private void deleteOwnedOutput(Path root) throws Exception {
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
            // Windows can delay visibility of recently closed output files.
        }
    }

    private void deleteTreeOnce(Path root) throws Exception {
        if (!Files.exists(root)) {
            return;
        }
        List<Path> paths;
        try (var entries = Files.walk(root)) {
            paths = entries.sorted(java.util.Comparator.reverseOrder()).toList();
        }
        for (Path path : paths) {
            Files.deleteIfExists(path);
        }
    }
}

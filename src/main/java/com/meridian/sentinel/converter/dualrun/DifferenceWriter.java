package com.meridian.sentinel.converter.dualrun;

import java.io.BufferedWriter;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Comparator;

public final class DifferenceWriter {

    public void write(Path path, ComparisonResult result) {
        Path parent = path.toAbsolutePath().getParent();
        try {
            if (parent != null) {
                Files.createDirectories(parent);
            }
            try (BufferedWriter writer =
                         Files.newBufferedWriter(path, StandardCharsets.UTF_8)) {
                writer.write("eventKey,workflowCode,legacyStatus,kafkaStatus,reason");
                writer.newLine();
                result.differences().stream()
                        .sorted(Comparator.comparing(DifferenceRow::eventKey))
                        .forEach(row -> {
                            try {
                                writer.write(row.eventKey());
                                writer.write(',');
                                writer.write(row.workflowCode().name());
                                writer.write(',');
                                writer.write(row.legacyStatus());
                                writer.write(',');
                                writer.write(row.kafkaStatus());
                                writer.write(',');
                                writer.write(row.reason());
                                writer.newLine();
                            } catch (IOException exception) {
                                throw new IllegalStateException(
                                        "Cannot write dual-run differences " + path,
                                        exception);
                            }
                        });
            }
        } catch (IOException exception) {
            throw new IllegalStateException(
                    "Cannot write dual-run differences " + path, exception);
        }
    }
}

package com.meridian.sentinel.converter.derivation;

import java.io.BufferedWriter;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Comparator;
import java.util.List;
import java.util.Objects;

public final class DerivedFinalStateWriter {

    private static final String HEADER =
            "eventKey,workflowCode,status,closed,versions,lastModified";

    public void write(Path path, List<DerivedFinalState> states) {
        Objects.requireNonNull(path, "path");
        Objects.requireNonNull(states, "states");
        Path parent = path.toAbsolutePath().getParent();
        try {
            if (parent != null) {
                Files.createDirectories(parent);
            }
            try (BufferedWriter writer = Files.newBufferedWriter(path, StandardCharsets.UTF_8)) {
                writer.write(HEADER);
                writer.newLine();
                for (DerivedFinalState state : states.stream()
                        .sorted(Comparator.comparing(DerivedFinalState::eventKey))
                        .toList()) {
                    writer.write(state.eventKey());
                    writer.write(',');
                    writer.write(state.workflowCode().name());
                    writer.write(',');
                    writer.write(state.status());
                    writer.write(',');
                    writer.write(Boolean.toString(state.closed()));
                    writer.write(',');
                    writer.write(Integer.toString(state.versions()));
                    writer.write(',');
                    writer.write(state.lastModified().toString());
                    writer.newLine();
                }
            }
        } catch (IOException exception) {
            throw new IllegalStateException("Cannot write derived final state " + path, exception);
        }
    }
}

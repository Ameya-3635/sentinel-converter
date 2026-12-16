package com.meridian.sentinel.converter.dualrun;

import com.meridian.sentinel.contract.model.WorkflowCode;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.LinkedHashMap;
import java.util.Map;

public final class ManifestDiff {

    public ManifestDiffResult compare(
            Path expectedManifest,
            ComparisonResult actual) {
        Map<String, DifferenceRow> expected = read(expectedManifest);
        Map<String, DifferenceRow> found = actual.differences().stream()
                .collect(java.util.stream.Collectors.toMap(
                        DifferenceRow::eventKey,
                        row -> row,
                        (left, right) -> left,
                        LinkedHashMap::new));

        long missing = expected.keySet().stream()
                .filter(key -> !found.containsKey(key))
                .count();
        long unexpected = found.keySet().stream()
                .filter(key -> !expected.containsKey(key))
                .count();
        long mismatched = found.entrySet().stream()
                .filter(entry -> expected.containsKey(entry.getKey()))
                .filter(entry -> !entry.getValue().equals(expected.get(entry.getKey())))
                .count();

        return new ManifestDiffResult(
                expected.size(),
                found.size(),
                missing,
                unexpected,
                mismatched);
    }

    private Map<String, DifferenceRow> read(Path path) {
        if (!Files.isRegularFile(path)) {
            throw new IllegalArgumentException(
                    "converter.compare.manifest does not exist or is not a file: " + path);
        }
        try {
            Map<String, DifferenceRow> rows = new LinkedHashMap<>();
            for (String line : Files.readAllLines(path, StandardCharsets.UTF_8)) {
                if (line.isBlank()
                        || line.startsWith("eventKey,workflowCode,legacyStatus,kafkaStatus,reason")) {
                    continue;
                }
                String[] fields = line.split(",", -1);
                if (fields.length != 5) {
                    throw new IllegalArgumentException(
                            "Invalid dual-run manifest row: " + line);
                }
                rows.put(fields[0], new DifferenceRow(
                        fields[0],
                        WorkflowCode.valueOf(fields[1]),
                        fields[2],
                        fields[3],
                        fields[4]));
            }
            return rows;
        } catch (IOException exception) {
            throw new IllegalArgumentException(
                    "Cannot read dual-run manifest " + path, exception);
        }
    }
}

package com.meridian.sentinel.converter.dualrun;

import java.util.ArrayList;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;

public final class DualRunComparator {

    public ComparisonResult compare(
            Map<String, StateRow> legacyState,
            Map<String, StateRow> kafkaState) {
        List<DifferenceRow> differences = new ArrayList<>();
        Set<String> keys = new LinkedHashSet<>();
        keys.addAll(legacyState.keySet());
        keys.addAll(kafkaState.keySet());
        keys.stream().sorted().forEach(key -> {
            StateRow legacy = legacyState.get(key);
            StateRow kafka = kafkaState.get(key);
            if (legacy == null) {
                differences.add(new DifferenceRow(
                        key,
                        kafka.workflowCode(),
                        "(missing)",
                        kafka.status(),
                        "KAFKA_ONLY"));
                return;
            }
            if (kafka == null) {
                differences.add(new DifferenceRow(
                        key,
                        legacy.workflowCode(),
                        legacy.status(),
                        "(missing)",
                        "rejected or waiting in the Hospital"));
                return;
            }
            String reason = mismatchReason(legacy, kafka);
            if (reason != null) {
                differences.add(new DifferenceRow(
                        key,
                        legacy.workflowCode(),
                        legacy.status(),
                        kafka.status(),
                        reason));
            }
        });
        return new ComparisonResult(differences);
    }

    private String mismatchReason(StateRow legacy, StateRow kafka) {
        if (!legacy.status().equals(kafka.status())) {
            return "STATUS_MISMATCH";
        }
        if (!legacy.lastModified().equals(kafka.lastModified())) {
            return "LAST_MODIFIED_MISMATCH";
        }
        if (legacy.closed() != kafka.closed()) {
            return "CLOSED_MISMATCH";
        }
        if (!legacy.workflowCode().equals(kafka.workflowCode())) {
            return "WORKFLOW_MISMATCH";
        }
        return null;
    }
}

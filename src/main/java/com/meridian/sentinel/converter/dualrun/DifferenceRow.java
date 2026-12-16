package com.meridian.sentinel.converter.dualrun;

import com.meridian.sentinel.contract.model.WorkflowCode;

import java.util.Objects;

public record DifferenceRow(
        String eventKey,
        WorkflowCode workflowCode,
        String legacyStatus,
        String kafkaStatus,
        String reason) {

    public DifferenceRow {
        Objects.requireNonNull(eventKey, "eventKey");
        Objects.requireNonNull(workflowCode, "workflowCode");
        Objects.requireNonNull(legacyStatus, "legacyStatus");
        Objects.requireNonNull(kafkaStatus, "kafkaStatus");
        Objects.requireNonNull(reason, "reason");
    }
}

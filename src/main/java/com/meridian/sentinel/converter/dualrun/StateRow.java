package com.meridian.sentinel.converter.dualrun;

import com.meridian.sentinel.contract.model.WorkflowCode;

import java.time.OffsetDateTime;
import java.util.Objects;

public record StateRow(
        String eventKey,
        WorkflowCode workflowCode,
        String status,
        boolean closed,
        int versions,
        OffsetDateTime lastModified) {

    public StateRow {
        Objects.requireNonNull(eventKey, "eventKey");
        Objects.requireNonNull(workflowCode, "workflowCode");
        Objects.requireNonNull(status, "status");
        Objects.requireNonNull(lastModified, "lastModified");
        if (versions < 1) {
            throw new IllegalArgumentException("versions must be at least 1");
        }
    }
}

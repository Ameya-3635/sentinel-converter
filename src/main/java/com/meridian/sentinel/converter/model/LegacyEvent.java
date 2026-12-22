package com.meridian.sentinel.converter.model;

import com.meridian.sentinel.contract.model.SourceSystem;
import com.meridian.sentinel.contract.model.WorkflowCode;

import java.time.LocalDate;
import java.time.OffsetDateTime;
import java.util.Map;
import java.util.Objects;

public record LegacyEvent(
        SourceSystem source,
        WorkflowCode workflow,
        LocalDate businessDate,
        String eventKey,
        String status,
        OffsetDateTime createdAt,
        OffsetDateTime lastModified,
        Map<String, String> fields) {

    public LegacyEvent {
        Objects.requireNonNull(source, "source");
        Objects.requireNonNull(workflow, "workflow");
        Objects.requireNonNull(businessDate, "businessDate");
        Objects.requireNonNull(eventKey, "eventKey");
        Objects.requireNonNull(status, "status");
        Objects.requireNonNull(lastModified, "lastModified");
        fields = Map.copyOf(fields);
    }
}

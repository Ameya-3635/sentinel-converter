package com.meridian.sentinel.converter.mapping;

import com.meridian.sentinel.converter.config.ConverterProperties;
import com.meridian.sentinel.contract.model.WorkflowCode;

import java.util.Locale;
import java.util.Map;

public final class StatusRules {

    private final ConverterProperties properties;

    public StatusRules(ConverterProperties properties) {
        this.properties = properties;
    }

    public String initialStatus(WorkflowCode workflow) {
        Map<String, String> statuses = properties.getInitialStatus();
        String configured = statuses.get(workflow.name());
        if (configured == null) {
            configured = statuses.get("default");
        }
        if (configured == null || configured.isBlank()) {
            throw new IllegalStateException("No initial status configured for workflow " + workflow);
        }
        return normalize(configured);
    }

    public boolean isClosing(String status) {
        String normalized = normalize(status);
        return properties.getClosingStatuses().stream()
                .map(this::normalize)
                .anyMatch(normalized::equals);
    }

    public String normalize(String status) {
        if (status == null || status.isBlank()) {
            throw new IllegalArgumentException("status is required");
        }
        return status.trim().toUpperCase(Locale.ROOT);
    }
}

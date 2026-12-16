package com.meridian.sentinel.converter.validation;

import com.fasterxml.jackson.databind.JsonNode;
import com.meridian.sentinel.contract.ContractOptions;
import com.meridian.sentinel.contract.EnvelopeParser;
import com.meridian.sentinel.contract.ParseOutcome;
import com.meridian.sentinel.contract.RecordSchemaValidator;
import com.meridian.sentinel.contract.SchemaViolation;

import java.util.HashSet;
import java.util.List;
import java.util.Objects;
import java.util.Set;

public final class ContractValidationGate {

    private final EnvelopeParser parser;
    private final RecordSchemaValidator validator;

    public ContractValidationGate(ContractOptions options) {
        Objects.requireNonNull(options, "options");
        if (!options.validateFormats()) {
            throw new IllegalArgumentException("contract format validation must be enabled");
        }
        this.parser = new EnvelopeParser(options);
        this.validator = new RecordSchemaValidator(options);
    }

    public ParseOutcome.Parsed validate(byte[] bytes) {
        ParseOutcome outcome = parser.parse(bytes);
        if (outcome instanceof ParseOutcome.Rejected rejected) {
            throw new IllegalArgumentException("Envelope rejected: " + rejected.reasonCode()
                    + ": " + rejected.detail());
        }
        ParseOutcome.Parsed parsed = (ParseOutcome.Parsed) outcome;
        String messageId = parsed.header().path("messageId").asText();
        String modelCode = parsed.header().path("modelCode").asText();
        Set<String> eventKeys = new HashSet<>();
        for (int index = 0; index < parsed.records().size(); index++) {
            JsonNode record = parsed.records().get(index);
            String eventKey = record.path("common").path("eventKey").asText();
            if (!eventKeys.add(eventKey)) {
                throw new IllegalArgumentException(messageId + " record " + index
                        + ": duplicate eventKey " + eventKey);
            }
            List<SchemaViolation> violations = validator.validate(modelCode, record);
            if (!violations.isEmpty()) {
                SchemaViolation first = violations.get(0);
                throw new IllegalArgumentException(messageId + " record " + index + ": "
                        + first.reasonCode() + ": " + first.path() + " " + first.keyword());
            }
        }
        return parsed;
    }
}

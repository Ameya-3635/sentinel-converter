package com.meridian.sentinel.converter.legacy;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.meridian.sentinel.contract.model.SourceSystem;
import com.meridian.sentinel.contract.model.WorkflowCode;
import com.meridian.sentinel.converter.mapping.Timestamps;
import com.meridian.sentinel.converter.model.LegacyEvent;

import java.io.IOException;
import java.nio.file.Path;
import java.time.LocalDate;
import java.time.OffsetDateTime;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

public final class LedgerOneParser {

    private static final Pattern DATE_PATTERN =
            Pattern.compile("ledgerone_signoff_(\\d{8})\\.json");
    private final ObjectMapper objectMapper;

    public LedgerOneParser(ObjectMapper objectMapper) {
        this.objectMapper = objectMapper;
    }

    public LedgerOneParser() {
        this(new ObjectMapper().findAndRegisterModules());
    }

    public List<LegacyEvent> parse(Path path) {
        try {
            JsonNode root = objectMapper.readTree(path.toFile());
            LocalDate fileDate = dateFromFile(path);
            LocalDate reportDate = requiredDate(root, "reportDate", path, "header");
            if (!reportDate.equals(fileDate)) {
                throw error(path, "header", "reportDate " + reportDate + " does not match file date " + fileDate);
            }
            JsonNode groups = root.get("groups");
            if (groups == null || !groups.isArray()) {
                throw error(path, "header", "groups must be an array");
            }

            List<LegacyEvent> events = new ArrayList<>();
            for (int index = 0; index < groups.size(); index++) {
                JsonNode group = groups.get(index);
                String row = "row " + (index + 1);
                String eventKey = requiredText(group, "workflowInstanceKey", path, row);
                Map<String, String> fields = new HashMap<>();
                fields.put("signOffGroup", requiredText(group, "signOffGroup", path, row));
                fields.put("globalBusinessLine", requiredText(group, "globalBusinessLine", path, row));
                fields.put("region", requiredText(group, "region", path, row));
                fields.put("comment", requiredText(group, "comment", path, row, true));
                JsonNode user = group.get("signOffUser");
                if (user == null || !user.isObject()) {
                    throw error(path, row + " " + eventKey, "signOffUser is required");
                }
                fields.put("ownerUid", requiredText(user, "uid", path, row + " " + eventKey));
                fields.put("ownerName", requiredText(user, "name", path, row + " " + eventKey));

                String status = requiredText(group, "state", path, row + " " + eventKey);
                OffsetDateTime lastModified = Timestamps.parseStrictUtc(
                        requiredText(group, "lastUpdate", path, row + " " + eventKey),
                        path + " " + row + " " + eventKey + " lastUpdate");
                events.add(new LegacyEvent(
                        SourceSystem.LEDGERONE,
                        WorkflowCode.PNL_SIGNOFF,
                        reportDate,
                        eventKey,
                        status.trim().toUpperCase(),
                        null,
                        lastModified,
                        fields));
            }
            return List.copyOf(events);
        } catch (IOException exception) {
            throw new IllegalArgumentException("Cannot parse " + path, exception);
        }
    }

    private LocalDate dateFromFile(Path path) {
        Matcher matcher = DATE_PATTERN.matcher(path.getFileName().toString());
        if (!matcher.matches()) {
            throw new IllegalArgumentException("Unexpected LedgerOne file name " + path);
        }
        return LocalDate.parse(matcher.group(1), java.time.format.DateTimeFormatter.BASIC_ISO_DATE);
    }

    private LocalDate requiredDate(JsonNode node, String field, Path path, String row) {
        try {
            return LocalDate.parse(requiredText(node, field, path, row));
        } catch (java.time.format.DateTimeParseException exception) {
            throw error(path, row, "invalid " + field, exception);
        }
    }

    private String requiredText(JsonNode node, String field, Path path, String row) {
        return requiredText(node, field, path, row, false);
    }

    private String requiredText(JsonNode node, String field, Path path, String row, boolean allowEmpty) {
        JsonNode value = node.get(field);
        if (value == null || !value.isTextual() || (!allowEmpty && value.textValue().isBlank())) {
            throw error(path, row, field + " is required");
        }
        return value.textValue();
    }

    private IllegalArgumentException error(Path path, String row, String message) {
        return new IllegalArgumentException(path + " " + row + ": " + message);
    }

    private IllegalArgumentException error(Path path, String row, String message, Exception cause) {
        return new IllegalArgumentException(path + " " + row + ": " + message, cause);
    }
}

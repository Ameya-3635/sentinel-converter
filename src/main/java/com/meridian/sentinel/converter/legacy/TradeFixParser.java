package com.meridian.sentinel.converter.legacy;

import com.fasterxml.jackson.dataformat.csv.CsvMapper;
import com.meridian.sentinel.contract.model.SourceSystem;
import com.meridian.sentinel.contract.model.WorkflowCode;
import com.meridian.sentinel.converter.mapping.Timestamps;
import com.meridian.sentinel.converter.model.LegacyEvent;

import java.io.IOException;
import java.io.Reader;
import java.nio.file.Path;
import java.time.LocalDate;
import java.time.format.DateTimeFormatter;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

public final class TradeFixParser {

    private static final Pattern FILE_PATTERN =
            Pattern.compile("TRADEFIX_EVENTS_(\\d{8})\\.csv");
    private static final List<String> HEADER = List.of(
            "EVENT_ID", "EVENT_TYPE", "PORTFOLIO", "BUSINESS_LINE", "OWNER_UID", "OWNER_NAME",
            "REGION", "NOTIONAL_EUR", "CCY", "STATUS", "CREATED_DT", "LAST_MODIFIED",
            "TRADE_REF", "HOD_NAME", "COMMENT", "RESERVED_01", "RESERVED_02", "RESERVED_03",
            "RESERVED_04", "RESERVED_05", "RESERVED_06", "RESERVED_07", "RESERVED_08",
            "RESERVED_09", "RESERVED_10", "RESERVED_11", "RESERVED_12", "RESERVED_13",
            "RESERVED_14", "RESERVED_15", "RESERVED_16", "RESERVED_17", "RESERVED_18",
            "RESERVED_19", "RESERVED_20", "RESERVED_21", "RESERVED_22", "RESERVED_23",
            "RESERVED_24", "RESERVED_25");
    private static final Pattern NOTIONAL_PATTERN = Pattern.compile("\\d+,\\d{2}");

    private final CsvMapper csvMapper;

    public TradeFixParser() {
        this(new CsvMapper());
    }

    public TradeFixParser(CsvMapper csvMapper) {
        this.csvMapper = csvMapper;
    }

    public List<LegacyEvent> parse(Path path) {
        LocalDate businessDate = dateFromFile(path);
        try (Reader headerReader = CsvRows.utf16Le(path);
             Reader rowsReader = CsvRows.utf16Le(path)) {
            CsvRows.requireHeader(path, CsvRows.header(headerReader, ';'), HEADER);
            List<Map<String, String>> rows = CsvRows.read(rowsReader, csvMapper, ';');
            List<LegacyEvent> events = new ArrayList<>();
            for (int index = 0; index < rows.size(); index++) {
                String rowLabel = "row " + (index + 2);
                Map<String, String> row = rows.get(index);
                String eventKey = required(row, "EVENT_ID", path, rowLabel);
                String notional = required(row, "NOTIONAL_EUR", path, rowLabel);
                if (!NOTIONAL_PATTERN.matcher(notional).matches()) {
                    throw error(path, rowLabel, "NOTIONAL_EUR must contain digits, comma and two digits");
                }
                java.util.HashMap<String, String> fields = new java.util.HashMap<>();
                fields.put("eventType", required(row, "EVENT_TYPE", path, rowLabel));
                fields.put("portfolio", required(row, "PORTFOLIO", path, rowLabel));
                fields.put("businessLine", required(row, "BUSINESS_LINE", path, rowLabel));
                fields.put("ownerUid", required(row, "OWNER_UID", path, rowLabel));
                fields.put("ownerName", required(row, "OWNER_NAME", path, rowLabel));
                fields.put("region", required(row, "REGION", path, rowLabel));
                fields.put("notionalEur", notional);
                fields.put("currency", required(row, "CCY", path, rowLabel));
                fields.put("tradeRef", required(row, "TRADE_REF", path, rowLabel));
                fields.put("hodName", required(row, "HOD_NAME", path, rowLabel));
                fields.put("comment", row.getOrDefault("COMMENT", ""));
                var createdAt = Timestamps.parseStrictUtc(
                        required(row, "CREATED_DT", path, rowLabel),
                        path + " " + rowLabel + " CREATED_DT");
                var lastModified = Timestamps.parseStrictUtc(
                        required(row, "LAST_MODIFIED", path, rowLabel),
                        path + " " + rowLabel + " LAST_MODIFIED");
                events.add(new LegacyEvent(
                        SourceSystem.TRADEFIX,
                        WorkflowCode.TRADE_AMEND,
                        businessDate,
                        eventKey,
                        required(row, "STATUS", path, rowLabel).trim().toUpperCase(),
                        createdAt,
                        lastModified,
                        fields));
            }
            return List.copyOf(events);
        } catch (IOException exception) {
            throw new IllegalArgumentException("Cannot parse " + path + ": " + exception.getMessage(),
                    exception);
        }
    }

    private LocalDate dateFromFile(Path path) {
        Matcher matcher = FILE_PATTERN.matcher(path.getFileName().toString());
        if (!matcher.matches()) {
            throw new IllegalArgumentException("Unexpected TradeFix file name " + path);
        }
        return LocalDate.parse(matcher.group(1), DateTimeFormatter.BASIC_ISO_DATE);
    }

    private String required(Map<String, String> row, String name, Path path, String rowLabel) {
        String value = row.get(name);
        if (value == null || value.isBlank()) {
            throw error(path, rowLabel, name + " is required");
        }
        return value;
    }

    private IllegalArgumentException error(Path path, String rowLabel, String message) {
        return new IllegalArgumentException(path + " " + rowLabel + ": " + message);
    }
}

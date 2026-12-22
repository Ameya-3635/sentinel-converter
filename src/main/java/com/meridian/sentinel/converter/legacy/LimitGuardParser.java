package com.meridian.sentinel.converter.legacy;

import com.fasterxml.jackson.dataformat.csv.CsvMapper;
import com.meridian.sentinel.contract.model.SourceSystem;
import com.meridian.sentinel.contract.model.WorkflowCode;
import com.meridian.sentinel.converter.config.ConverterProperties;
import com.meridian.sentinel.converter.mapping.Timestamps;
import com.meridian.sentinel.converter.model.LegacyEvent;

import javax.xml.stream.XMLInputFactory;
import javax.xml.stream.XMLStreamConstants;
import javax.xml.stream.XMLStreamException;
import javax.xml.stream.XMLStreamReader;
import java.io.IOException;
import java.io.InputStream;
import java.io.Reader;
import java.math.BigDecimal;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.LocalDate;
import java.time.OffsetDateTime;
import java.time.ZoneId;
import java.time.format.DateTimeFormatter;
import java.time.format.DateTimeParseException;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Deque;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Set;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

public final class LimitGuardParser {

    private static final DateTimeFormatter BASIC_DATE = DateTimeFormatter.BASIC_ISO_DATE;
    private static final Pattern FILE_PATTERN =
            Pattern.compile("limitguard_(rates|equity|credit)_(\\d{8})\\.csv");
    private static final List<String> RATES_HEADER = List.of(
            "BREACH_ID", "BOOK", "BREACH_TYPE", "CCY", "BREACH_VALUE", "LIMIT_VALUE",
            "OWNER_UID", "TECHNICAL", "STATUS", "FIRST_SEEN", "LAST_MODIFIED");
    private static final List<String> EQUITY_HEADER = List.of(
            "ID", "BOOK_CODE", "TYPE", "BREACH_AMT", "LIMIT_AMT", "STRATEGY_OWNER",
            "IS_TECH", "STATE", "FIRST_DATE", "UPDATED");
    private static final List<String> CREDIT_HEADER = List.of(
            "BreachRef", "Book", "BreachKind", "Exposure", "Limit", "Owner",
            "Technical(Y/N)", "Status", "Opened", "Modified");

    private final CsvMapper csvMapper;
    private final ZoneId creditZone;
    private final boolean requireContext;

    public LimitGuardParser() {
        this(new CsvMapper(), ZoneId.of("UTC"), true);
    }

    public LimitGuardParser(ConverterProperties properties) {
        this(new CsvMapper(),
                ZoneId.of(properties.getTimezoneAssumption().getLimitguardCredit()),
                properties.getLimitguard().isRequireContext());
    }

    LimitGuardParser(CsvMapper csvMapper, ZoneId creditZone, boolean requireContext) {
        this.csvMapper = csvMapper;
        this.creditZone = creditZone;
        this.requireContext = requireContext;
    }

    public List<LegacyEvent> parse(Path path) {
        Matcher matcher = fileMatcher(path);
        String dateText = matcher.group(2);
        Path context = path.getParent().resolve("limitguard_context_" + dateText + ".xml");
        return parse(path, context);
    }

    public List<LegacyEvent> parse(Path path, Path contextPath) {
        Matcher matcher = fileMatcher(path);
        LocalDate businessDate = LocalDate.parse(matcher.group(2), BASIC_DATE);
        Map<String, List<Map<String, String>>> contexts = parseContext(contextPath, businessDate);
        return parse(path, businessDate, contexts);
    }

    private List<LegacyEvent> parse(
            Path path, LocalDate businessDate,
            Map<String, List<Map<String, String>>> contexts) {
        Matcher matcher = fileMatcher(path);
        LocalDate fileDate = LocalDate.parse(matcher.group(2), BASIC_DATE);
        if (!fileDate.equals(businessDate)) {
            throw new IllegalArgumentException(path + ": file date " + fileDate
                    + " does not match context business date " + businessDate);
        }
        Layout layout = Layout.valueOf(matcher.group(1).toUpperCase(Locale.ROOT));
        try (Reader headerReader = CsvRows.utf8(path);
             Reader rowsReader = CsvRows.utf8(path)) {
            CsvRows.requireHeader(path, CsvRows.header(headerReader, ','), layout.header);
            List<Map<String, String>> rows = CsvRows.read(rowsReader, csvMapper, ',');
            List<LegacyEvent> events = new ArrayList<>();
            for (int index = 0; index < rows.size(); index++) {
                events.add(mapRow(path, "row " + (index + 2), rows.get(index), layout,
                        businessDate, contexts));
            }
            return List.copyOf(events);
        } catch (IOException exception) {
            throw new IllegalArgumentException("Cannot parse " + path, exception);
        }
    }

    public List<LegacyEvent> parseDay(Path legacyDirectory, LocalDate businessDate) {
        String date = businessDate.format(BASIC_DATE);
        Path contextPath = legacyDirectory.resolve("limitguard_context_" + date + ".xml");
        Map<String, List<Map<String, String>>> contexts =
                parseContext(contextPath, businessDate);
        List<LegacyEvent> events = new ArrayList<>();
        for (Layout layout : Layout.values()) {
            events.addAll(parse(
                    legacyDirectory.resolve("limitguard_" + layout.name().toLowerCase(Locale.ROOT)
                            + "_" + date + ".csv"),
                    businessDate,
                    contexts));
        }
        Set<String> eventKeys = events.stream()
                .map(LegacyEvent::eventKey)
                .collect(java.util.stream.Collectors.toSet());
        List<String> orphaned = contexts.keySet().stream()
                .filter(key -> !eventKeys.contains(key))
                .toList();
        if (!orphaned.isEmpty()) {
            throw new IllegalArgumentException("Orphaned LimitGuard context ids " + orphaned
                    + " for " + businessDate);
        }
        return List.copyOf(events);
    }

    private LegacyEvent mapRow(Path path, String rowLabel, Map<String, String> row,
                               Layout layout, LocalDate businessDate,
                               Map<String, List<Map<String, String>>> contexts) {
        String eventKey = required(row, layout.eventKey, path, rowLabel);
        List<Map<String, String>> limits = contexts.get(eventKey);
        if (requireContext && (limits == null || limits.isEmpty())) {
            throw error(path, rowLabel, "missing LimitGuard context for " + eventKey);
        }

        String breachValue = required(row, layout.breachValue, path, rowLabel);
        String limitValue = required(row, layout.limitValue, path, rowLabel);
        parseDecimal(breachValue, layout.breachValue, path, rowLabel);
        parseDecimal(limitValue, layout.limitValue, path, rowLabel);
        String technical = parseBoolean(
                required(row, layout.technical, path, rowLabel), layout, path, rowLabel);

        OffsetDateTime createdAt = parseCreatedAt(
                required(row, layout.createdAt, path, rowLabel), layout, path, rowLabel);
        OffsetDateTime lastModified = parseLastModified(
                required(row, layout.lastModified, path, rowLabel), layout, path, rowLabel);

        Map<String, String> fields = new LinkedHashMap<>();
        fields.put("deskFamily", layout.name());
        fields.put("breachType", required(row, layout.breachType, path, rowLabel));
        fields.put("bookCode", required(row, layout.bookCode, path, rowLabel));
        fields.put("breachValue", breachValue);
        fields.put("limitValue", limitValue);
        fields.put("strategyOwnerUid", required(row, layout.owner, path, rowLabel));
        fields.put("isTechnical", technical);
        fields.put("currency", layout.currency == null ? "" : required(row, layout.currency, path, rowLabel));
        addContextFields(fields, limits == null ? List.of() : limits);

        return new LegacyEvent(
                SourceSystem.LIMITGUARD,
                WorkflowCode.MANDATE_BREACH,
                businessDate,
                eventKey,
                required(row, layout.status, path, rowLabel).trim().toUpperCase(Locale.ROOT),
                createdAt,
                lastModified,
                fields);
    }

    private OffsetDateTime parseCreatedAt(String value, Layout layout, Path path, String rowLabel) {
        if (layout == Layout.RATES) {
            return Timestamps.parseStrictUtc(value, path + " " + rowLabel + " " + layout.createdAt);
        }
        try {
            return LocalDate.parse(value).atStartOfDay(java.time.ZoneOffset.UTC).toOffsetDateTime();
        } catch (DateTimeParseException exception) {
            throw error(path, rowLabel, "invalid " + layout.createdAt + " date '" + value + "'");
        }
    }

    private OffsetDateTime parseLastModified(String value, Layout layout, Path path, String rowLabel) {
        if (layout == Layout.CREDIT) {
            return Timestamps.parseAssumedZone(value, creditZone,
                    path + " " + rowLabel + " " + layout.lastModified);
        }
        return Timestamps.parseStrictUtc(value,
                path + " " + rowLabel + " " + layout.lastModified);
    }

    private String parseBoolean(String value, Layout layout, Path path, String rowLabel) {
        boolean valid = switch (layout) {
            case RATES, CREDIT -> value.equals("Y") || value.equals("N");
            case EQUITY -> value.equals("True") || value.equals("False");
        };
        if (!valid) {
            throw error(path, rowLabel, layout.technical + " has invalid boolean '" + value + "'");
        }
        return Boolean.toString(value.equals("Y") || value.equals("True"));
    }

    private BigDecimal parseDecimal(String value, String field, Path path, String rowLabel) {
        try {
            return new BigDecimal(value);
        } catch (NumberFormatException exception) {
            throw error(path, rowLabel, "invalid decimal " + field + " '" + value + "'");
        }
    }

    private Map<String, List<Map<String, String>>> parseContext(
            Path path, LocalDate expectedDate) {
        XMLInputFactory factory = XMLInputFactory.newFactory();
        factory.setProperty(XMLInputFactory.IS_SUPPORTING_EXTERNAL_ENTITIES, false);
        factory.setProperty(XMLInputFactory.SUPPORT_DTD, false);
        factory.setProperty(XMLInputFactory.IS_REPLACING_ENTITY_REFERENCES, false);
        Map<String, List<Map<String, String>>> result = new LinkedHashMap<>();
        try (InputStream input = Files.newInputStream(path)) {
            XMLStreamReader reader = factory.createXMLStreamReader(input);
            String currentId = null;
            Deque<String> elements = new ArrayDeque<>();
            try {
                while (reader.hasNext()) {
                    int type = reader.next();
                    if (type == XMLStreamConstants.DTD || type == XMLStreamConstants.ENTITY_REFERENCE) {
                        throw new IllegalArgumentException(path + ": DTD and entity references are not allowed");
                    }
                    if (type == XMLStreamConstants.END_ELEMENT) {
                        String element = elements.pollLast();
                        if (element == null || !element.equals(reader.getLocalName())) {
                            throw new IllegalArgumentException(path
                                    + ": invalid XML nesting at " + reader.getLocalName());
                        }
                        if ("breach".equals(element)) {
                            currentId = null;
                        }
                    }
                    if (type != XMLStreamConstants.START_ELEMENT) {
                        continue;
                    }
                    switch (reader.getLocalName()) {
                        case "context" -> {
                            if (!elements.isEmpty()) {
                                throw new IllegalArgumentException(path
                                        + ": context must be the root element");
                            }
                            LocalDate date = LocalDate.parse(requiredAttribute(reader, "businessDate", path));
                            if (!date.equals(expectedDate)) {
                                throw new IllegalArgumentException(path
                                        + ": context businessDate does not match file date");
                            }
                        }
                        case "breach" -> {
                            if (elements.size() != 1 || !"context".equals(elements.peekLast())) {
                                throw new IllegalArgumentException(path
                                        + ": breach must be directly inside context");
                            }
                            currentId = requiredAttribute(reader, "id", path);
                            if (result.putIfAbsent(currentId, new ArrayList<>()) != null) {
                                throw new IllegalArgumentException(path
                                        + ": duplicate breach context id " + currentId);
                            }
                        }
                        case "limit" -> {
                            if (elements.size() != 2 || !"breach".equals(elements.peekLast())
                                    || currentId == null) {
                                throw new IllegalArgumentException(path + ": limit outside breach");
                            }
                            Map<String, String> limit = Map.of(
                                    "limitName", requiredAttribute(reader, "name", path),
                                    "riskType", requiredAttribute(reader, "riskType", path),
                                    "level", requiredAttribute(reader, "level", path),
                                    "ccy", requiredAttribute(reader, "ccy", path));
                            result.get(currentId).add(limit);
                        }
                        default -> throw new IllegalArgumentException(path
                                + ": unexpected element " + reader.getLocalName());
                    }
                    elements.addLast(reader.getLocalName());
                }
                if (!elements.isEmpty()) {
                    throw new IllegalArgumentException(path + ": unclosed XML elements");
                }
            } finally {
                reader.close();
            }
            for (var entry : result.entrySet()) {
                if (entry.getValue().isEmpty()) {
                    throw new IllegalArgumentException(path + ": breach " + entry.getKey()
                            + " has no context limits");
                }
            }
            return result;
        } catch (IOException | XMLStreamException exception) {
            throw new IllegalArgumentException("Cannot parse LimitGuard context " + path, exception);
        }
    }

    private static void addContextFields(Map<String, String> fields,
                                         List<Map<String, String>> limits) {
        fields.put("contextLimitCount", Integer.toString(limits.size()));
        for (int index = 0; index < limits.size(); index++) {
            for (var entry : limits.get(index).entrySet()) {
                fields.put("contextLimit." + index + "." + entry.getKey(), entry.getValue());
            }
        }
    }

    private static String requiredAttribute(XMLStreamReader reader, String name, Path path) {
        String value = reader.getAttributeValue(null, name);
        if (value == null || value.isBlank()) {
            throw new IllegalArgumentException(path + ": attribute " + name + " is required");
        }
        return value;
    }

    private Matcher fileMatcher(Path path) {
        Matcher matcher = FILE_PATTERN.matcher(path.getFileName().toString());
        if (!matcher.matches()) {
            throw new IllegalArgumentException("Unexpected LimitGuard file name " + path);
        }
        return matcher;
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

    private enum Layout {
        RATES(RATES_HEADER, "BREACH_ID", "BREACH_TYPE", "BOOK", "BREACH_VALUE",
                "LIMIT_VALUE", "OWNER_UID", "TECHNICAL", "STATUS", "FIRST_SEEN",
                "LAST_MODIFIED", "CCY"),
        EQUITY(EQUITY_HEADER, "ID", "TYPE", "BOOK_CODE", "BREACH_AMT",
                "LIMIT_AMT", "STRATEGY_OWNER", "IS_TECH", "STATE", "FIRST_DATE",
                "UPDATED", null),
        CREDIT(CREDIT_HEADER, "BreachRef", "BreachKind", "Book", "Exposure",
                "Limit", "Owner", "Technical(Y/N)", "Status", "Opened",
                "Modified", null);

        private final List<String> header;
        private final String eventKey;
        private final String breachType;
        private final String bookCode;
        private final String breachValue;
        private final String limitValue;
        private final String owner;
        private final String technical;
        private final String status;
        private final String createdAt;
        private final String lastModified;
        private final String currency;

        Layout(List<String> header, String eventKey, String breachType, String bookCode,
               String breachValue, String limitValue, String owner, String technical,
               String status, String createdAt, String lastModified, String currency) {
            this.header = header;
            this.eventKey = eventKey;
            this.breachType = breachType;
            this.bookCode = bookCode;
            this.breachValue = breachValue;
            this.limitValue = limitValue;
            this.owner = owner;
            this.technical = technical;
            this.status = status;
            this.createdAt = createdAt;
            this.lastModified = lastModified;
            this.currency = currency;
        }
    }
}

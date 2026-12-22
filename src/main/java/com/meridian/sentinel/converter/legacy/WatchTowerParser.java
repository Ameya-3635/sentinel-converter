package com.meridian.sentinel.converter.legacy;

import com.meridian.sentinel.contract.model.SourceSystem;
import com.meridian.sentinel.contract.model.WorkflowCode;
import com.meridian.sentinel.converter.mapping.Timestamps;
import com.meridian.sentinel.converter.model.LegacyEvent;

import javax.xml.stream.XMLInputFactory;
import javax.xml.stream.XMLStreamConstants;
import javax.xml.stream.XMLStreamException;
import javax.xml.stream.XMLStreamReader;
import java.io.IOException;
import java.io.InputStream;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.LocalDate;
import java.time.OffsetDateTime;
import java.time.format.DateTimeFormatter;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

public final class WatchTowerParser {

    private static final Pattern DATE_PATTERN =
            Pattern.compile("watchtower_alerts_(\\d{8})\\.xml");

    public List<LegacyEvent> parse(Path path) {
        XMLInputFactory factory = XMLInputFactory.newFactory();
        factory.setProperty(XMLInputFactory.IS_SUPPORTING_EXTERNAL_ENTITIES, false);
        factory.setProperty(XMLInputFactory.SUPPORT_DTD, false);
        factory.setProperty(XMLInputFactory.IS_REPLACING_ENTITY_REFERENCES, false);

        try (InputStream input = Files.newInputStream(path)) {
            XMLStreamReader reader = factory.createXMLStreamReader(input);
            try {
                LocalDate fileDate = dateFromFile(path);
                LocalDate rootDate = null;
                AlertBuilder current = null;
                String element = null;
                List<LegacyEvent> events = new ArrayList<>();
                while (reader.hasNext()) {
                    int type = reader.next();
                    if (type == XMLStreamConstants.DTD) {
                        throw new IllegalArgumentException(path + ": DTD declarations are not allowed");
                    }
                    if (type == XMLStreamConstants.START_ELEMENT) {
                        element = reader.getLocalName();
                        if ("alerts".equals(element)) {
                            rootDate = LocalDate.parse(attribute(reader, "businessDate", path));
                            if (!rootDate.equals(fileDate)) {
                                throw new IllegalArgumentException(path
                                        + ": alerts businessDate does not match file date");
                            }
                        } else if ("alert".equals(element)) {
                            if (rootDate == null) {
                                throw new IllegalArgumentException(path + ": alert before alerts root");
                            }
                            current = new AlertBuilder(
                                    attribute(reader, "id", path),
                                    rootDate);
                        } else if ("subject".equals(element)) {
                            requireCurrent(path, current);
                            current.subjects.add(attribute(reader, "id", path));
                        } else if ("reviewer".equals(element)) {
                            requireCurrent(path, current);
                            current.reviewerUid = attribute(reader, "uid", path);
                        }
                    } else if (type == XMLStreamConstants.CHARACTERS && current != null && element != null) {
                        if (!reader.isWhiteSpace()) {
                            current.text.put(element, reader.getText().trim());
                        }
                    } else if (type == XMLStreamConstants.END_ELEMENT) {
                        if ("alert".equals(reader.getLocalName())) {
                            requireCurrent(path, current);
                            events.add(current.build(path));
                            current = null;
                        }
                        element = null;
                    } else if (type == XMLStreamConstants.ENTITY_REFERENCE) {
                        throw new IllegalArgumentException(path + ": XML entity references are not allowed");
                    }
                }
                return List.copyOf(events);
            } finally {
                reader.close();
            }
        } catch (IOException | XMLStreamException exception) {
            throw new IllegalArgumentException("Cannot parse secure XML " + path, exception);
        }
    }

    private LocalDate dateFromFile(Path path) {
        Matcher matcher = DATE_PATTERN.matcher(path.getFileName().toString());
        if (!matcher.matches()) {
            throw new IllegalArgumentException("Unexpected WatchTower file name " + path);
        }
        return LocalDate.parse(matcher.group(1), DateTimeFormatter.BASIC_ISO_DATE);
    }

    private String attribute(XMLStreamReader reader, String name, Path path) {
        String value = reader.getAttributeValue(null, name);
        if (value == null || value.isBlank()) {
            throw new IllegalArgumentException(path + ": attribute " + name + " is required");
        }
        return value;
    }

    private static void requireCurrent(Path path, AlertBuilder current) {
        if (current == null) {
            throw new IllegalArgumentException(path + ": element outside alert");
        }
    }

    private static final class AlertBuilder {
        private final String id;
        private final LocalDate businessDate;
        private final List<String> subjects = new ArrayList<>();
        private final Map<String, String> text = new LinkedHashMap<>();
        private String reviewerUid;

        private AlertBuilder(String id, LocalDate businessDate) {
            this.id = id;
            this.businessDate = businessDate;
        }

        private LegacyEvent build(Path path) {
            String context = path + " " + id;
            Map<String, String> fields = new LinkedHashMap<>();
            fields.put("alertType", required("type", context));
            fields.put("subjectIds", String.join(",", subjects));
            fields.put("escalatedTo", required("escalatedTo", context));
            fields.put("reviewerUid", requiredValue(reviewerUid, "reviewer uid", context));
            fields.put("policyCode", required("policy", context));
            fields.put("channel", required("channel", context));
            fields.put("comment", text.getOrDefault("comment", ""));
            OffsetDateTime createdAt = Timestamps.parseStrictUtc(
                    required("raisedOn", context), context + " raisedOn");
            OffsetDateTime lastModified = Timestamps.parseStrictUtc(
                    required("lastModified", context), context + " lastModified");
            if (subjects.isEmpty()) {
                throw new IllegalArgumentException(context + ": at least one subject is required");
            }
            return new LegacyEvent(
                    SourceSystem.WATCHTOWER,
                    WorkflowCode.COMMS_ALERT,
                    businessDate,
                    id,
                    required("status", context).toUpperCase(),
                    createdAt,
                    lastModified,
                    fields);
        }

        private String required(String element, String context) {
            return requiredValue(text.get(element), element, context);
        }

        private String requiredValue(String value, String element, String context) {
            if (value == null || value.isBlank()) {
                throw new IllegalArgumentException(context + ": " + element + " is required");
            }
            return value;
        }
    }
}

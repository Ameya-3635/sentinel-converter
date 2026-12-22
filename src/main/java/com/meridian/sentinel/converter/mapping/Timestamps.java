package com.meridian.sentinel.converter.mapping;

import java.time.DateTimeException;
import java.time.OffsetDateTime;
import java.time.ZoneId;
import java.time.format.DateTimeParseException;
import java.time.format.DateTimeFormatter;

public final class Timestamps {

    private Timestamps() {
    }

    public static OffsetDateTime parseStrictUtc(String value, String context) {
        if (value == null || value.isBlank()) {
            throw failure(context, "timestamp is required");
        }
        try {
            OffsetDateTime timestamp = OffsetDateTime.parse(value);
            if (!timestamp.getOffset().equals(java.time.ZoneOffset.UTC)) {
                throw failure(context, "timestamp must be UTC with a trailing Z");
            }
            return timestamp;
        } catch (DateTimeParseException exception) {
            throw failure(context, "invalid ISO-8601 UTC timestamp '" + value + "'", exception);
        }
    }

    public static OffsetDateTime parseAssumedZone(String value, ZoneId zone, String context) {
        if (value == null || value.isBlank()) {
            throw failure(context, "timestamp is required");
        }
        try {
            DateTimeFormatter formatter = DateTimeFormatter.ofPattern("uuuu-MM-dd HH:mm:ss");
            return java.time.LocalDateTime.parse(value, formatter)
                    .atZone(zone)
                    .toOffsetDateTime()
                    .withOffsetSameInstant(java.time.ZoneOffset.UTC);
        } catch (DateTimeException exception) {
            throw failure(context, "invalid zone-less timestamp '" + value + "'", exception);
        }
    }

    private static IllegalArgumentException failure(String context, String message) {
        return new IllegalArgumentException(context + ": " + message);
    }

    private static IllegalArgumentException failure(String context, String message, Exception cause) {
        return new IllegalArgumentException(context + ": " + message, cause);
    }
}

package com.meridian.sentinel.converter.legacy;

import com.fasterxml.jackson.databind.MappingIterator;
import com.fasterxml.jackson.dataformat.csv.CsvMapper;
import com.fasterxml.jackson.dataformat.csv.CsvSchema;

import java.io.IOException;
import java.io.Reader;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.util.List;
import java.util.Map;

final class CsvRows {

    private CsvRows() {
    }

    static List<String> header(Reader reader, char delimiter) throws IOException {
        StringBuilder header = new StringBuilder();
        int current;
        while ((current = reader.read()) != -1 && current != '\n' && current != '\r') {
            header.append((char) current);
        }
        if (header.isEmpty()) {
            throw new IOException("CSV header is missing");
        }
        return List.of(header.toString().split(
                java.util.regex.Pattern.quote(String.valueOf(delimiter)), -1));
    }

    static List<String> header(Path path, char delimiter) throws IOException {
        try (Reader reader = Files.newBufferedReader(path)) {
            StringBuilder header = new StringBuilder();
            int current;
            while ((current = reader.read()) != -1 && current != '\n' && current != '\r') {
                header.append((char) current);
            }
            if (header.isEmpty()) {
                throw new IOException("CSV header is missing");
            }
            return List.of(header.toString().split(java.util.regex.Pattern.quote(
                    String.valueOf(delimiter)), -1));
        }
    }

    static List<Map<String, String>> read(Reader reader, CsvMapper csvMapper, char delimiter)
            throws IOException {
        CsvSchema schema = CsvSchema.emptySchema()
                .withHeader()
                .withColumnSeparator(delimiter);
        try (MappingIterator<Map<String, String>> rows =
                     csvMapper.readerFor(Map.class).with(schema).readValues(reader)) {
            return rows.readAll();
        }
    }

    static Reader utf8(Path path) throws IOException {
        return Files.newBufferedReader(path);
    }

    static Reader utf16Le(Path path) throws IOException {
        if (Files.size(path) < 2) {
            throw new IOException("UTF-16 LE BOM is missing");
        }
        byte[] prefix = new byte[2];
        try (var input = Files.newInputStream(path, StandardOpenOption.READ)) {
            if (input.read(prefix) != 2 || prefix[0] != (byte) 0xFF || prefix[1] != (byte) 0xFE) {
                throw new IOException("UTF-16 LE BOM FF FE is required");
            }
        }
        return java.nio.channels.Channels.newReader(
                java.nio.channels.Channels.newChannel(
                        Files.newInputStream(path, StandardOpenOption.READ)),
                java.nio.charset.StandardCharsets.UTF_16);
    }

    static void requireHeader(Path path, List<String> actual, List<String> expected) {
        if (!actual.equals(expected)) {
            throw new IllegalArgumentException(path + ": unexpected header; expected " + expected
                    + " but was " + actual);
        }
    }
}

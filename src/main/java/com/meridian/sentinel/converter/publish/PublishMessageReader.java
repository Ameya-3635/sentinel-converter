package com.meridian.sentinel.converter.publish;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.meridian.sentinel.contract.KafkaConventions;
import com.meridian.sentinel.contract.model.SourceSystem;
import com.meridian.sentinel.converter.config.ConverterProperties;
import com.meridian.sentinel.converter.envelope.ManifestEntry;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.LocalDate;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

public final class PublishMessageReader {

    private static final String MANIFEST_HEADER =
            "seq,topic,messageId,sourceSystem,businessDate,phase,recordCount,key";

    private final ObjectMapper objectMapper = new ObjectMapper();

    public List<PublishMessage> read(Path outputDirectory, ConverterProperties properties)
            throws IOException {
        Path manifestPath = outputDirectory.resolve("manifest.csv");
        List<String> rows = Files.readAllLines(manifestPath, StandardCharsets.UTF_8);
        if (rows.isEmpty() || !MANIFEST_HEADER.equals(rows.get(0))) {
            throw new IllegalArgumentException("Invalid publish manifest header: " + manifestPath);
        }

        List<ManifestEntry> entries = parseManifest(rows.subList(1, rows.size()), manifestPath);
        Map<String, byte[]> payloadsById = readPayloads(
                outputDirectory, entries, properties);
        List<PublishMessage> messages = new ArrayList<>();
        for (ManifestEntry entry : entries) {
            byte[] payload = payloadsById.remove(entry.messageId());
            if (payload == null) {
                throw new IllegalArgumentException(
                        "Manifest message is missing from JSONL output: " + entry.messageId());
            }
            messages.add(new PublishMessage(entry, payload));
        }
        if (!payloadsById.isEmpty()) {
            throw new IllegalArgumentException(
                    "JSONL output contains messages missing from the manifest");
        }
        if (messages.isEmpty()) {
            throw new IllegalArgumentException("Publish manifest contains no messages");
        }
        return List.copyOf(messages);
    }

    private List<ManifestEntry> parseManifest(List<String> rows, Path manifestPath) {
        List<ManifestEntry> entries = new ArrayList<>();
        Map<String, Boolean> seenIds = new HashMap<>();
        for (int index = 0; index < rows.size(); index++) {
            String[] fields = rows.get(index).split(",", -1);
            if (fields.length != 8) {
                throw new IllegalArgumentException(
                        "Invalid manifest row " + (index + 2) + " in " + manifestPath);
            }
            try {
                ManifestEntry entry = new ManifestEntry(
                        Integer.parseInt(fields[0]),
                        fields[1],
                        fields[2],
                        SourceSystem.valueOf(fields[3]),
                        LocalDate.parse(fields[4]),
                        Integer.parseInt(fields[5]),
                        Integer.parseInt(fields[6]),
                        fields[7]);
                if (entry.seq() != index + 1 || seenIds.putIfAbsent(entry.messageId(), true) != null) {
                    throw new IllegalArgumentException(
                            "Manifest sequence or messageId is duplicated");
                }
                entries.add(entry);
            } catch (RuntimeException exception) {
                throw new IllegalArgumentException(
                        "Invalid manifest row " + (index + 2) + " in " + manifestPath,
                        exception);
            }
        }
        return entries;
    }

    private Map<String, byte[]> readPayloads(
            Path outputDirectory,
            List<ManifestEntry> entries,
            ConverterProperties properties) throws IOException {
        Map<String, byte[]> payloads = new HashMap<>();
        Map<String, String> manifestTopics = new HashMap<>();
        for (ManifestEntry entry : entries) {
            manifestTopics.put(entry.messageId(), entry.topic());
        }
        for (String topic : entries.stream().map(ManifestEntry::topic).distinct().toList()) {
            Path jsonlPath = outputDirectory.resolve(topic + ".jsonl");
            for (String line : Files.readAllLines(jsonlPath, StandardCharsets.UTF_8)) {
                if (line.isBlank()) {
                    continue;
                }
                byte[] bytes = line.getBytes(StandardCharsets.UTF_8);
                JsonNode envelope = objectMapper.readTree(bytes);
                JsonNode header = envelope.path("header");
                String messageId = requiredText(header, "messageId", jsonlPath);
                String modelCode = requiredText(header, "modelCode", jsonlPath);
                String expectedTopic = KafkaConventions.topicFor(modelCode)
                        + properties.getKafka().getTopicSuffix();
                if (!expectedTopic.equals(topic)) {
                    throw new IllegalArgumentException(
                            "Envelope " + messageId + " belongs on " + expectedTopic
                                    + ", not " + topic);
                }
                if (!topic.equals(manifestTopics.get(messageId))) {
                    throw new IllegalArgumentException(
                            "Manifest topic does not match JSONL message " + messageId);
                }
                if (payloads.putIfAbsent(messageId, bytes) != null) {
                    throw new IllegalArgumentException(
                            "Duplicate messageId in JSONL output: " + messageId);
                }
            }
        }
        return payloads;
    }

    private String requiredText(JsonNode node, String field, Path source) {
        JsonNode value = node.get(field);
        if (value == null || !value.isTextual() || value.textValue().isBlank()) {
            throw new IllegalArgumentException(
                    "Missing " + field + " in JSONL output " + source);
        }
        return value.textValue();
    }
}

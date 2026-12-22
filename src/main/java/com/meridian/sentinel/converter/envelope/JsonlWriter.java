package com.meridian.sentinel.converter.envelope;

import com.meridian.sentinel.contract.EnvelopeSerializer;
import com.meridian.sentinel.contract.KafkaConventions;
import com.meridian.sentinel.contract.model.Envelope;

import java.io.BufferedWriter;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;

public final class JsonlWriter {

    private final EnvelopeSerializer serializer;

    public JsonlWriter() {
        this(new EnvelopeSerializer());
    }

    JsonlWriter(EnvelopeSerializer serializer) {
        this.serializer = Objects.requireNonNull(serializer, "serializer");
    }

    public List<ManifestEntry> write(Path outputDirectory, List<Envelope> envelopes,
                                     String topicSuffix) {
        Objects.requireNonNull(outputDirectory, "outputDirectory");
        Objects.requireNonNull(envelopes, "envelopes");
        Objects.requireNonNull(topicSuffix, "topicSuffix");
        Map<String, List<byte[]>> lines = new LinkedHashMap<>();
        List<ManifestEntry> manifest = new ArrayList<>();
        try {
            Files.createDirectories(outputDirectory);
            for (Envelope envelope : envelopes) {
                byte[] bytes = serializer.toBytes(envelope);
                String topic = KafkaConventions.topicFor(envelope.header().modelCode()) + topicSuffix;
                lines.computeIfAbsent(topic, ignored -> new ArrayList<>()).add(bytes);
                int phase;
                String messageId = envelope.header().messageId();
                try {
                    phase = Integer.parseInt(messageId.split("-CNV", 2)[1].substring(0, 1));
                } catch (RuntimeException exception) {
                    throw new IllegalArgumentException(
                            "Cannot determine phase from messageId " + messageId, exception);
                }
                manifest.add(new ManifestEntry(
                        manifest.size() + 1,
                        topic,
                        messageId,
                        envelope.header().sourceSystem(),
                        envelope.header().businessDate(),
                        phase,
                        envelope.header().recordCount(),
                        KafkaConventions.kafkaKey(envelope)));
            }
            for (Map.Entry<String, List<byte[]>> file : lines.entrySet()) {
                try (var output = Files.newOutputStream(
                        outputDirectory.resolve(file.getKey() + ".jsonl"),
                        StandardOpenOption.CREATE, StandardOpenOption.TRUNCATE_EXISTING)) {
                    for (byte[] bytes : file.getValue()) {
                        output.write(bytes);
                        output.write('\n');
                    }
                }
            }
            writeManifest(outputDirectory.resolve("manifest.csv"), manifest);
            return List.copyOf(manifest);
        } catch (IOException exception) {
            throw new IllegalStateException("Cannot write envelope output " + outputDirectory,
                    exception);
        }
    }

    private void writeManifest(Path path, List<ManifestEntry> entries) throws IOException {
        try (BufferedWriter writer = Files.newBufferedWriter(
                path, StandardCharsets.UTF_8, StandardOpenOption.CREATE,
                StandardOpenOption.TRUNCATE_EXISTING)) {
            writer.write("seq,topic,messageId,"
                    + KafkaConventions.SOURCE_SYSTEM_HEADER
                    + ",businessDate,phase,recordCount,key");
            writer.newLine();
            for (ManifestEntry entry : entries) {
                writer.write(entry.seq() + "," + entry.topic() + "," + entry.messageId() + ","
                        + entry.sourceSystem() + "," + entry.businessDate() + ","
                        + entry.phase() + "," + entry.recordCount() + "," + entry.kafkaKey());
                writer.newLine();
            }
        }
    }
}

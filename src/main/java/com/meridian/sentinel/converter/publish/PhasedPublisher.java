package com.meridian.sentinel.converter.publish;

import com.meridian.sentinel.contract.KafkaConventions;
import com.meridian.sentinel.converter.config.ConverterProperties;
import com.meridian.sentinel.converter.envelope.ManifestEntry;
import org.apache.kafka.clients.admin.AdminClient;
import org.apache.kafka.clients.admin.OffsetSpec;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.clients.producer.RecordMetadata;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.header.Headers;
import org.apache.kafka.common.TopicPartitionInfo;

import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;

public final class PhasedPublisher {

    private final KafkaProducer<String, byte[]> producer;
    private final AdminClient adminClient;
    private final ConverterProperties properties;
    private final BarrierWaiter barrierWaiter;

    public PhasedPublisher(
            KafkaProducer<String, byte[]> producer,
            AdminClient adminClient,
            ConverterProperties properties) {
        this.producer = producer;
        this.adminClient = adminClient;
        this.properties = properties;
        this.barrierWaiter = new BarrierWaiter(adminClient, properties);
    }

    public int publish(List<PublishMessage> messages) {
        if (messages.isEmpty()) {
            throw new IllegalArgumentException("No messages were provided for publishing");
        }
        List<PublishMessage> ordered = messages.stream()
                .sorted(Comparator
                        .comparing((PublishMessage message) ->
                                message.metadata().businessDate())
                        .thenComparingInt(message -> message.metadata().phase())
                        .thenComparingInt(message -> message.metadata().seq()))
                .toList();

        int delivered = 0;
        try {
            for (List<PublishMessage> phase : phases(ordered)) {
                List<RecordMetadata> acknowledgments = new ArrayList<>();
                for (PublishMessage message : phase) {
                    acknowledgments.add(send(message));
                    delivered++;
                }
                verifyDelivery(phase, acknowledgments);
                if (properties.getBarrier().isEnabled()) {
                    barrierWaiter.await();
                }
            }
            return delivered;
        } catch (BarrierTimeoutException exception) {
            throw exception.withDeliveredMessages(delivered);
        } catch (PublishException exception) {
            throw exception.withDeliveredMessages(delivered);
        }
    }

    private List<List<PublishMessage>> phases(List<PublishMessage> ordered) {
        Map<PhaseKey, List<PublishMessage>> grouped = new LinkedHashMap<>();
        for (PublishMessage message : ordered) {
            ManifestEntry entry = message.metadata();
            grouped.computeIfAbsent(new PhaseKey(entry.businessDate(), entry.phase()),
                    ignored -> new ArrayList<>()).add(message);
        }
        return List.copyOf(grouped.values());
    }

    private RecordMetadata send(PublishMessage message) {
        ManifestEntry metadata = message.metadata();
        if (metadata.kafkaKey().isBlank()) {
            throw new IllegalArgumentException(
                    "Manifest key is empty for " + metadata.messageId());
        }
        String suffix = properties.getKafka().getTopicSuffix();
        if (!suffix.isEmpty() && !metadata.topic().endsWith(suffix)) {
            throw new IllegalArgumentException(
                    "Refusing to publish topic without configured suffix: " + metadata.topic());
        }
        ProducerRecord<String, byte[]> record = new ProducerRecord<>(
                metadata.topic(), metadata.kafkaKey(), message.payload());
        Headers headers = record.headers();
        headers.add(KafkaConventions.SOURCE_SYSTEM_HEADER,
                metadata.sourceSystem().name().getBytes(StandardCharsets.UTF_8));
        headers.add(KafkaConventions.CONTRACT_VERSION_HEADER,
                properties.getContractVersion().getBytes(StandardCharsets.UTF_8));
        try {
            return producer.send(record).get(
                    properties.getKafka().getSendTimeoutMs(), TimeUnit.MILLISECONDS);
        } catch (InterruptedException exception) {
            Thread.currentThread().interrupt();
            throw new PublishException(
                    "Interrupted while publishing " + metadata.messageId(), exception);
        } catch (ExecutionException | TimeoutException exception) {
            throw new PublishException(
                    "Could not publish " + metadata.messageId(), exception);
        } catch (RuntimeException exception) {
            throw new PublishException(
                    "Could not publish " + metadata.messageId(), exception);
        }
    }

    private Map<TopicPartition, Long> endOffsets(Iterable<String> topics) {
        Map<TopicPartition, OffsetSpec> requests = new HashMap<>();
        try {
            Map<String, org.apache.kafka.clients.admin.TopicDescription> descriptions =
                    adminClient.describeTopics(
                            java.util.stream.StreamSupport.stream(topics.spliterator(), false)
                                    .distinct().toList())
                            .allTopicNames().get(
                                    properties.getKafka().getSendTimeoutMs(),
                                    TimeUnit.MILLISECONDS);
            for (org.apache.kafka.clients.admin.TopicDescription description : descriptions.values()) {
                for (TopicPartitionInfo partition : description.partitions()) {
                    requests.put(new TopicPartition(
                            description.name(), partition.partition()), OffsetSpec.latest());
                }
            }
            Map<TopicPartition, Long> totals = new HashMap<>();
            adminClient.listOffsets(requests).all().get(
                    properties.getKafka().getSendTimeoutMs(), TimeUnit.MILLISECONDS)
                    .forEach((partition, info) ->
                            totals.put(partition, info.offset()));
            return totals;
        } catch (InterruptedException exception) {
            Thread.currentThread().interrupt();
            throw new PublishException("Interrupted while checking Kafka delivery", exception);
        } catch (ExecutionException | TimeoutException exception) {
            throw new PublishException("Could not verify Kafka delivery", exception);
        }
    }

    private void verifyDelivery(
            List<PublishMessage> phase,
            List<RecordMetadata> acknowledgments) {
        if (acknowledgments.size() != phase.size()) {
            throw new PublishException(
                    "Delivery acknowledgement mismatch: expected " + phase.size()
                            + ", received " + acknowledgments.size());
        }
        Map<TopicPartition, Long> endOffsets =
                endOffsets(acknowledgments.stream().map(RecordMetadata::topic).toList());
        for (RecordMetadata acknowledgment : acknowledgments) {
            TopicPartition sent = new TopicPartition(
                    acknowledgment.topic(), acknowledgment.partition());
            long endOffset = endOffsets.getOrDefault(sent, 0L);
            if (endOffset <= acknowledgment.offset()) {
                throw new PublishException(
                        "Delivery offset mismatch for " + sent
                                + ": ack offset " + acknowledgment.offset()
                                + ", end offset " + endOffset);
            }
        }
    }

    private List<String> topicsIn(List<PublishMessage> messages) {
        return messages.stream()
                .map(message -> message.metadata().topic())
                .distinct()
                .toList();
    }

    private record PhaseKey(java.time.LocalDate businessDate, int phase) {
    }
}

package com.meridian.sentinel.converter.publish;

import com.meridian.sentinel.contract.KafkaConventions;
import com.meridian.sentinel.converter.config.ConverterProperties;
import org.apache.kafka.clients.admin.AdminClient;
import org.apache.kafka.clients.admin.OffsetSpec;
import org.apache.kafka.clients.consumer.OffsetAndMetadata;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.TopicPartitionInfo;
import org.apache.kafka.common.errors.GroupIdNotFoundException;
import org.apache.kafka.common.errors.TimeoutException;

import java.util.HashMap;
import java.util.Map;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;

public final class BarrierWaiter {

    private final AdminClient adminClient;
    private final ConverterProperties properties;

    public BarrierWaiter(AdminClient adminClient, ConverterProperties properties) {
        this.adminClient = adminClient;
        this.properties = properties;
    }

    public void await() {
        ConverterProperties.Barrier barrier = properties.getBarrier();
        Map<String, String> groupIds = barrier.getGroupIds();
        Map<String, String> groupsByTopic = Map.of(
                KafkaConventions.SIGN_TOPIC + properties.getKafka().getTopicSuffix(),
                requiredGroup(groupIds, "sign"),
                KafkaConventions.ALERT_TOPIC + properties.getKafka().getTopicSuffix(),
                requiredGroup(groupIds, "alert"),
                KafkaConventions.BREACH_TOPIC + properties.getKafka().getTopicSuffix(),
                requiredGroup(groupIds, "breach"));

        long deadline = System.nanoTime()
                + TimeUnit.SECONDS.toNanos(barrier.getTimeoutS());
        while (System.nanoTime() < deadline) {
            long remainingMs = Math.max(1,
                    TimeUnit.NANOSECONDS.toMillis(deadline - System.nanoTime()));
            if (allGroupsCaughtUp(groupsByTopic, remainingMs)) {
                return;
            }
            long sleepMs = Math.min(barrier.getPollIntervalMs(), remainingMs);
            try {
                Thread.sleep(sleepMs);
            } catch (InterruptedException exception) {
                Thread.currentThread().interrupt();
                throw new IllegalStateException("Kafka consumption barrier was interrupted",
                        exception);
            }
        }
        throw new BarrierTimeoutException(
                "Timed out waiting for consumer groups to reach topic end offsets");
    }

    private boolean allGroupsCaughtUp(Map<String, String> groupsByTopic, long timeoutMs) {
        Map<TopicPartition, Long> endOffsets = endOffsets(groupsByTopic.keySet(), timeoutMs);
        for (Map.Entry<String, String> entry : groupsByTopic.entrySet()) {
            Map<TopicPartition, OffsetAndMetadata> committed = committedOffsets(
                    entry.getValue(), timeoutMs);
            for (Map.Entry<TopicPartition, Long> expected : endOffsets.entrySet()) {
                if (!expected.getKey().topic().equals(entry.getKey())) {
                    continue;
                }
                OffsetAndMetadata actual = committed.get(expected.getKey());
                if (actual == null || actual.offset() != expected.getValue()) {
                    return false;
                }
            }
        }
        return true;
    }

    private Map<TopicPartition, Long> endOffsets(Iterable<String> topics, long timeoutMs) {
        Map<TopicPartition, OffsetSpec> requests = new HashMap<>();
        try {
            java.util.List<String> topicNames =
                    java.util.stream.StreamSupport.stream(topics.spliterator(), false)
                            .distinct().toList();
            Map<String, org.apache.kafka.clients.admin.TopicDescription> descriptions =
                    adminClient.describeTopics(topicNames).allTopicNames()
                            .get(timeoutMs, TimeUnit.MILLISECONDS);
            for (org.apache.kafka.clients.admin.TopicDescription description : descriptions.values()) {
                for (TopicPartitionInfo partition : description.partitions()) {
                    requests.put(new TopicPartition(
                            description.name(), partition.partition()), OffsetSpec.latest());
                }
            }
            Map<TopicPartition, Long> result = new HashMap<>();
            adminClient.listOffsets(requests).all().get(timeoutMs, TimeUnit.MILLISECONDS)
                    .forEach((partition, info) -> result.put(partition, info.offset()));
            return result;
        } catch (InterruptedException exception) {
            Thread.currentThread().interrupt();
            throw new IllegalStateException("Could not read Kafka end offsets", exception);
        } catch (ExecutionException | java.util.concurrent.TimeoutException exception) {
            throw new IllegalStateException("Could not read Kafka end offsets", exception);
        }
    }

    private Map<TopicPartition, OffsetAndMetadata> committedOffsets(
            String groupId, long timeoutMs) {
        try {
            return adminClient.listConsumerGroupOffsets(groupId)
                    .partitionsToOffsetAndMetadata()
                    .get(timeoutMs, TimeUnit.MILLISECONDS);
        } catch (InterruptedException exception) {
            Thread.currentThread().interrupt();
            throw new IllegalStateException(
                    "Could not read committed offsets for consumer group " + groupId, exception);
        } catch (ExecutionException exception) {
            if (exception.getCause() instanceof GroupIdNotFoundException
                    || exception.getCause() instanceof TimeoutException) {
                return Map.of();
            }
            throw new IllegalStateException(
                    "Could not read committed offsets for consumer group " + groupId, exception);
        } catch (java.util.concurrent.TimeoutException exception) {
            return Map.of();
        }
    }

    private String requiredGroup(Map<String, String> groupIds, String key) {
        String groupId = groupIds.get(key);
        if (groupId == null || groupId.isBlank()) {
            throw new IllegalArgumentException(
                    "converter.barrier.group-ids." + key + " must be configured");
        }
        return groupId;
    }
}

package com.meridian.sentinel.converter.publish;

import com.meridian.sentinel.contract.KafkaConventions;
import com.meridian.sentinel.converter.config.ConverterProperties;
import org.apache.kafka.clients.admin.AdminClient;
import org.apache.kafka.clients.admin.NewTopic;
import org.apache.kafka.clients.admin.TopicDescription;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;

public final class TopicProvisioner {

    private static final short REPLICATION_FACTOR = 1;

    public void provision(AdminClient adminClient, ConverterProperties properties) {
        if (!properties.getKafka().isCreateTopics()) {
            return;
        }

        String suffix = properties.getKafka().getTopicSuffix();
        if (suffix.isBlank()) {
            throw new IllegalArgumentException(
                    "converter.kafka.create-topics requires a non-empty topic suffix");
        }

        List<String> topics = List.of(
                KafkaConventions.SIGN_TOPIC + suffix,
                KafkaConventions.ALERT_TOPIC + suffix,
                KafkaConventions.BREACH_TOPIC + suffix);
        try {
            Set<String> existing = adminClient.listTopics().names().get(
                    properties.getKafka().getSendTimeoutMs(), TimeUnit.MILLISECONDS);
            List<NewTopic> missing = new ArrayList<>();
            for (String topic : topics) {
                if (!topic.endsWith(suffix)) {
                    throw new IllegalArgumentException(
                            "Refusing to create topic without configured suffix: " + topic);
                }
                if (!existing.contains(topic)) {
                    missing.add(new NewTopic(
                            topic,
                            properties.getKafka().getPartitions(),
                            REPLICATION_FACTOR));
                }
            }
            if (!missing.isEmpty()) {
                adminClient.createTopics(missing).all().get(
                        properties.getKafka().getSendTimeoutMs(), TimeUnit.MILLISECONDS);
            }
            waitForTopicMetadata(adminClient, topics, properties);
        } catch (InterruptedException exception) {
            Thread.currentThread().interrupt();
            throw new IllegalStateException("Topic provisioning was interrupted", exception);
        } catch (java.util.concurrent.ExecutionException
                 | java.util.concurrent.TimeoutException exception) {
            throw new IllegalStateException("Could not provision suffixed Kafka topics", exception);
        }
    }

    private void waitForTopicMetadata(
            AdminClient adminClient,
            List<String> topics,
            ConverterProperties properties) throws InterruptedException, ExecutionException,
            TimeoutException {
        long deadline = System.nanoTime()
                + TimeUnit.MILLISECONDS.toNanos(properties.getKafka().getSendTimeoutMs());
        while (true) {
            long remaining = deadline - System.nanoTime();
            if (remaining <= 0) {
                throw new TimeoutException("Timed out waiting for Kafka topic metadata");
            }
            try {
                Map<String, TopicDescription> descriptions =
                        adminClient.describeTopics(topics).allTopicNames().get(
                                remaining, TimeUnit.NANOSECONDS);
                descriptions.forEach((topic, description) -> {
                    if (description.partitions().size()
                            != properties.getKafka().getPartitions()) {
                        throw new IllegalStateException(
                                "Topic " + topic + " has " + description.partitions().size()
                                        + " partitions; expected "
                                        + properties.getKafka().getPartitions());
                    }
                });
                return;
            } catch (ExecutionException exception) {
                Throwable cause = exception.getCause();
                if (cause instanceof org.apache.kafka.common.errors.UnknownTopicOrPartitionException) {
                    Thread.sleep(50);
                    continue;
                }
                throw exception;
            }
        }
    }
}

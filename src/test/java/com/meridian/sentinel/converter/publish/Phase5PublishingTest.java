package com.meridian.sentinel.converter.publish;

import com.meridian.sentinel.contract.KafkaConventions;
import com.meridian.sentinel.contract.model.SourceSystem;
import com.meridian.sentinel.converter.config.ConverterProperties;
import com.meridian.sentinel.converter.envelope.ManifestEntry;
import org.apache.kafka.clients.admin.AdminClient;
import org.apache.kafka.clients.admin.OffsetSpec;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.clients.consumer.OffsetAndMetadata;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.serialization.ByteArrayDeserializer;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.springframework.kafka.test.EmbeddedKafkaBroker;
import org.springframework.kafka.test.EmbeddedKafkaKraftBroker;

import java.nio.charset.StandardCharsets;
import java.net.ServerSocket;
import java.time.Duration;
import java.time.LocalDate;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Properties;
import java.util.UUID;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class Phase5PublishingTest {

    private static EmbeddedKafkaBroker broker;

    @BeforeAll
    static void startBroker() {
        broker = new EmbeddedKafkaKraftBroker(1, 3);
        broker.afterPropertiesSet();
    }

    @AfterAll
    static void stopBroker() {
        broker.destroy();
    }

    @Test
    void publishesManifestOrderMetadataAndVerifiesThirtyFiveDeliveries() throws Exception {
        String suffix = suffix();
        ConverterProperties properties = properties(suffix, false);
        try (AdminClient admin = KafkaClientFactory.createAdminClient(properties);
             KafkaProducer<String, byte[]> producer = KafkaClientFactory.createProducer(properties)) {
            new TopicProvisioner().provision(admin, properties);
            List<PublishMessage> messages = messages(suffix);

            assertThat(new PhasedPublisher(producer, admin, properties).publish(messages))
                    .isEqualTo(35);
            List<ConsumerRecord<String, byte[]>> received = readAll(properties, 35);

            assertThat(received).hasSize(35);
            assertThat(received).allSatisfy(record -> {
                assertThat(record.key()).startsWith("event-");
                assertThat(new String(record.headers().lastHeader(
                        KafkaConventions.SOURCE_SYSTEM_HEADER).value(), StandardCharsets.UTF_8))
                        .isNotBlank();
                assertThat(new String(record.headers().lastHeader(
                        KafkaConventions.CONTRACT_VERSION_HEADER).value(), StandardCharsets.UTF_8))
                        .isEqualTo(properties.getContractVersion());
            });
            assertThat(received.stream().filter(record ->
                    record.topic().equals(KafkaConventions.SIGN_TOPIC + suffix)).count())
                    .isEqualTo(22);
            assertThat(received.stream().filter(record ->
                    record.topic().equals(KafkaConventions.ALERT_TOPIC + suffix)).count())
                    .isEqualTo(6);
            assertThat(received.stream().filter(record ->
                    record.topic().equals(KafkaConventions.BREACH_TOPIC + suffix)).count())
                    .isEqualTo(7);
        }
    }

    @Test
    void waitsForConsumerCommitBeforePublishingNextPhase() throws Exception {
        String suffix = suffix();
        ConverterProperties properties = properties(suffix, true);
        properties.getBarrier().setTimeoutS(10);
        properties.getBarrier().setPollIntervalMs(25);
        properties.getBarrier().setGroupIds(Map.of(
                "sign", "sign-" + suffix,
                "alert", "alert-" + suffix,
                "breach", "breach-" + suffix));
        String signTopic = KafkaConventions.SIGN_TOPIC + suffix;
        try (AdminClient admin = KafkaClientFactory.createAdminClient(properties);
             KafkaProducer<String, byte[]> producer = KafkaClientFactory.createProducer(properties)) {
            new TopicProvisioner().provision(admin, properties);
            initializeZeroOffsets(properties, signTopic);
            initializeZeroOffsets(properties, KafkaConventions.ALERT_TOPIC + suffix);
            initializeZeroOffsets(properties, KafkaConventions.BREACH_TOPIC + suffix);

            CountDownLatch consumerReady = new CountDownLatch(1);
            CountDownLatch phaseOneObserved = new CountDownLatch(1);
            CountDownLatch allowCommit = new CountDownLatch(1);
            ExecutorService consumerExecutor = Executors.newSingleThreadExecutor();
            ExecutorService publisherExecutor = Executors.newSingleThreadExecutor();
            try {
                Future<?> consumer = consumerExecutor.submit(() -> {
                    try (KafkaConsumer<String, byte[]> kafkaConsumer = consumer(
                            properties, "sign-" + suffix)) {
                        List<TopicPartition> partitions = partitions(signTopic);
                        kafkaConsumer.assign(partitions);
                        kafkaConsumer.commitSync(zeroOffsets(partitions));
                        consumerReady.countDown();
                        AtomicInteger seen = new AtomicInteger();
                        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(8);
                        while (seen.get() < 2 && System.nanoTime() < deadline) {
                            seen.addAndGet(kafkaConsumer.poll(Duration.ofMillis(100)).count());
                            if (seen.get() == 1) {
                                phaseOneObserved.countDown();
                                if (!allowCommit.await(5, TimeUnit.SECONDS)) {
                                    throw new IllegalStateException("Test did not release commit");
                                }
                            }
                            if (seen.get() > 0) {
                                kafkaConsumer.commitSync();
                            }
                        }
                        if (seen.get() != 2) {
                            throw new IllegalStateException("Consumer did not receive both phases");
                        }
                    } catch (InterruptedException exception) {
                        Thread.currentThread().interrupt();
                        throw new IllegalStateException(exception);
                    }
                });
                assertThat(consumerReady.await(5, TimeUnit.SECONDS)).isTrue();

                Future<Integer> publishing = publisherExecutor.submit(() ->
                        new PhasedPublisher(producer, admin, properties)
                                .publish(List.of(message(signTopic, 1, 1), message(signTopic, 2, 2))));
                assertThat(phaseOneObserved.await(5, TimeUnit.SECONDS)).isTrue();
                assertThat(endOffset(admin, KafkaConventions.SIGN_TOPIC + suffix)).isEqualTo(1);

                allowCommit.countDown();
                assertThat(publishing.get(10, TimeUnit.SECONDS)).isEqualTo(2);
                consumer.get(5, TimeUnit.SECONDS);
                assertThat(endOffset(admin, signTopic)).isEqualTo(2);
            } finally {
                allowCommit.countDown();
                consumerExecutor.shutdownNow();
                publisherExecutor.shutdownNow();
            }
        }
    }

    @Test
    void refusesToProvisionTopicsWithoutASuffix() {
        ConverterProperties properties = properties("", false);
        properties.getKafka().setCreateTopics(true);

        assertThatThrownBy(() -> new TopicProvisioner().provision(null, properties))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("non-empty topic suffix");
    }

    @Test
    void barrierTimeoutLeavesTheNextPhaseUnpublished() throws Exception {
        String suffix = suffix();
        ConverterProperties properties = properties(suffix, true);
        properties.getBarrier().setTimeoutS(1);
        properties.getBarrier().setPollIntervalMs(25);
        properties.getBarrier().setGroupIds(Map.of(
                "sign", "sign-" + suffix,
                "alert", "alert-" + suffix,
                "breach", "breach-" + suffix));
        String signTopic = KafkaConventions.SIGN_TOPIC + suffix;
        try (AdminClient admin = KafkaClientFactory.createAdminClient(properties);
             KafkaProducer<String, byte[]> producer = KafkaClientFactory.createProducer(properties)) {
            new TopicProvisioner().provision(admin, properties);

            Throwable thrown = org.assertj.core.api.Assertions.catchThrowable(() ->
                    new PhasedPublisher(producer, admin, properties)
                            .publish(List.of(message(signTopic, 1, 1), message(signTopic, 2, 2))));
            assertThat(thrown).isInstanceOf(BarrierTimeoutException.class);
            assertThat(((BarrierTimeoutException) thrown).deliveredMessages()).isEqualTo(1);
            assertThat(thrown.getMessage()).contains("after 1 delivered messages");
            assertThat(endOffset(admin, signTopic)).isEqualTo(1);
        }
    }

    @Test
    void readsActualTopicPartitionsInsteadOfConfiguredPartitionCount() throws Exception {
        String suffix = suffix();
        ConverterProperties properties = properties(suffix, false);
        properties.getKafka().setPartitions(1);
        properties.getKafka().setCreateTopics(false);
        String signTopic = KafkaConventions.SIGN_TOPIC + suffix;
        try (AdminClient admin = KafkaClientFactory.createAdminClient(properties);
             KafkaProducer<String, byte[]> producer = KafkaClientFactory.createProducer(properties)) {
            properties.getKafka().setCreateTopics(true);
            properties.getKafka().setPartitions(3);
            new TopicProvisioner().provision(admin, properties);
            properties.getKafka().setPartitions(1);
            properties.getKafka().setCreateTopics(false);

            assertThat(new PhasedPublisher(producer, admin, properties)
                    .publish(List.of(message(signTopic, 1, 1))))
                    .isEqualTo(1);
        }
    }

    @Test
    void closedBrokerFailsWithinTimeoutWithZeroConfirmedDeliveries() throws Exception {
        int closedPort;
        try (ServerSocket socket = new ServerSocket(0)) {
            closedPort = socket.getLocalPort();
        }
        ConverterProperties properties = properties(suffix(), false);
        properties.getKafka().setBootstrapServers("127.0.0.1:" + closedPort);
        properties.getKafka().setCreateTopics(false);
        properties.getKafka().setSendTimeoutMs(1_000);
        try (AdminClient admin = KafkaClientFactory.createAdminClient(properties);
             KafkaProducer<String, byte[]> producer = KafkaClientFactory.createProducer(properties)) {
            long started = System.nanoTime();
            Throwable thrown = org.assertj.core.api.Assertions.catchThrowable(() ->
                    new PhasedPublisher(producer, admin, properties)
                            .publish(List.of(message(
                                    KafkaConventions.SIGN_TOPIC
                                            + properties.getKafka().getTopicSuffix(),
                                    1,
                                    1))));

            assertThat(thrown).isInstanceOf(PublishException.class);
            assertThat(((PublishException) thrown).deliveredMessages()).isZero();
            assertThat(TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - started))
                    .isLessThan(5_000);
        }
    }

    private static ConverterProperties properties(String suffix, boolean barrierEnabled) {
        ConverterProperties properties = new ConverterProperties();
        properties.getKafka().setBootstrapServers(broker.getBrokersAsString());
        properties.getKafka().setTopicSuffix(suffix);
        properties.getKafka().setCreateTopics(true);
        properties.getKafka().setPartitions(3);
        properties.getKafka().setSendTimeoutMs(5_000);
        properties.getBarrier().setEnabled(barrierEnabled);
        properties.getBarrier().setTimeoutS(2);
        properties.getBarrier().setPollIntervalMs(25);
        return properties;
    }

    private static String suffix() {
        return ".phase5-" + UUID.randomUUID().toString().replace("-", "");
    }

    private static List<PublishMessage> messages(String suffix) {
        List<PublishMessage> messages = new ArrayList<>();
        int sequence = 1;
        for (int index = 0; index < 22; index++) {
            messages.add(message(KafkaConventions.SIGN_TOPIC + suffix,
                    sequence, index < 11 ? 1 : 2));
            sequence++;
        }
        for (int index = 0; index < 6; index++) {
            messages.add(message(KafkaConventions.ALERT_TOPIC + suffix,
                    sequence, index < 3 ? 1 : 2));
            sequence++;
        }
        for (int index = 0; index < 7; index++) {
            messages.add(message(KafkaConventions.BREACH_TOPIC + suffix,
                    sequence, index < 4 ? 1 : 2));
            sequence++;
        }
        return messages;
    }

    private static PublishMessage message(String topic, int sequence, int phase) {
        SourceSystem source = topic.contains(".alert")
                ? SourceSystem.WATCHTOWER
                : topic.contains(".breach") ? SourceSystem.LIMITGUARD : SourceSystem.LEDGERONE;
        ManifestEntry metadata = new ManifestEntry(
                sequence,
                topic,
                "message-" + sequence,
                source,
                LocalDate.of(2026, 11, 2),
                phase,
                1,
                "event-" + sequence);
        return new PublishMessage(metadata,
                ("payload-" + sequence).getBytes(StandardCharsets.UTF_8));
    }

    private static List<ConsumerRecord<String, byte[]>> readAll(
            ConverterProperties properties, int expectedCount) {
        List<TopicPartition> partitions = new ArrayList<>();
        for (String base : List.of(
                KafkaConventions.SIGN_TOPIC,
                KafkaConventions.ALERT_TOPIC,
                KafkaConventions.BREACH_TOPIC)) {
            partitions.addAll(partitions(base + properties.getKafka().getTopicSuffix()));
        }
        try (KafkaConsumer<String, byte[]> consumer = consumer(properties, "reader-" + suffix())) {
            consumer.assign(partitions);
            consumer.seekToBeginning(partitions);
            List<ConsumerRecord<String, byte[]>> received = new ArrayList<>();
            long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(10);
            while (received.size() < expectedCount && System.nanoTime() < deadline) {
                consumer.poll(Duration.ofMillis(100)).forEach(received::add);
            }
            return received;
        }
    }

    private static KafkaConsumer<String, byte[]> consumer(
            ConverterProperties properties, String groupId) {
        Properties config = new Properties();
        config.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG,
                properties.getKafka().getBootstrapServers());
        config.put(ConsumerConfig.GROUP_ID_CONFIG, groupId);
        config.put(ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, false);
        config.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest");
        config.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class);
        config.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, ByteArrayDeserializer.class);
        return new KafkaConsumer<>(config);
    }

    private static List<TopicPartition> partitions(String topic) {
        List<TopicPartition> partitions = new ArrayList<>();
        for (int partition = 0; partition < 3; partition++) {
            partitions.add(new TopicPartition(topic, partition));
        }
        return partitions;
    }

    private static Map<TopicPartition, OffsetAndMetadata> zeroOffsets(
            List<TopicPartition> partitions) {
        Map<TopicPartition, OffsetAndMetadata> offsets = new HashMap<>();
        partitions.forEach(partition -> offsets.put(partition, new OffsetAndMetadata(0)));
        return offsets;
    }

    private static void initializeZeroOffsets(
            ConverterProperties properties, String topic) {
        try (KafkaConsumer<String, byte[]> consumer = consumer(
                properties, groupFor(topic, properties))) {
            List<TopicPartition> partitions = partitions(topic);
            consumer.assign(partitions);
            consumer.commitSync(zeroOffsets(partitions));
        }
    }

    private static String groupFor(String topic, ConverterProperties properties) {
        if (topic.startsWith(KafkaConventions.SIGN_TOPIC)) {
            return properties.getBarrier().getGroupIds().get("sign");
        }
        if (topic.startsWith(KafkaConventions.ALERT_TOPIC)) {
            return properties.getBarrier().getGroupIds().get("alert");
        }
        return properties.getBarrier().getGroupIds().get("breach");
    }

    private static long endOffset(AdminClient admin, String topic) throws Exception {
        Map<TopicPartition, OffsetSpec> requests = new HashMap<>();
        for (int partition = 0; partition < 3; partition++) {
            requests.put(new TopicPartition(topic, partition), OffsetSpec.latest());
        }
        return admin.listOffsets(requests).all().get(5, TimeUnit.SECONDS).values().stream()
                .mapToLong(info -> info.offset()).sum();
    }
}

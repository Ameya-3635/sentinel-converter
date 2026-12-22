package com.meridian.sentinel.converter.publish;

import com.meridian.sentinel.contract.KafkaConventions;
import com.meridian.sentinel.contract.model.SourceSystem;
import com.meridian.sentinel.converter.config.ConverterProperties;
import com.meridian.sentinel.converter.conversion.ConversionPipeline;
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
import org.junit.jupiter.api.Test;
import org.testcontainers.containers.KafkaContainer;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import org.testcontainers.utility.DockerImageName;

import java.net.ServerSocket;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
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

@Testcontainers(disabledWithoutDocker = true)
class Phase7TestcontainersKafkaTest {

    @Container
    private static final KafkaContainer BROKER = new KafkaContainer(
            DockerImageName.parse("confluentinc/cp-kafka:7.6.1"));

    @Test
    void publishesAndReadsGoldenPackMessagesOnARealBroker() throws Exception {
        String suffix = suffix();
        ConverterProperties properties = properties(suffix, false);
        Path ownedDirectory = Path.of("target", "phase7-kafka-" + UUID.randomUUID());
        Path output = ownedDirectory.resolve("conversion");
        try {
            new ConversionPipeline(properties).convert(output);
            List<PublishMessage> messages = new PublishMessageReader().read(output, properties);

            try (AdminClient admin = KafkaClientFactory.createAdminClient(properties);
                 KafkaProducer<String, byte[]> producer =
                         KafkaClientFactory.createProducer(properties)) {
                new TopicProvisioner().provision(admin, properties);

                assertThat(new PhasedPublisher(producer, admin, properties).publish(messages))
                        .isEqualTo(35);
                assertThat(endOffset(admin, KafkaConventions.SIGN_TOPIC + suffix)).isEqualTo(22);
                assertThat(endOffset(admin, KafkaConventions.ALERT_TOPIC + suffix)).isEqualTo(6);
                assertThat(endOffset(admin, KafkaConventions.BREACH_TOPIC + suffix)).isEqualTo(7);

                List<ConsumerRecord<String, byte[]>> received = readAll(properties, 35);
                assertThat(received).hasSize(35);
                assertThat(received).allSatisfy(record -> {
                    assertThat(record.key()).isNotBlank();
                    assertThat(record.headers().lastHeader(
                            KafkaConventions.SOURCE_SYSTEM_HEADER)).isNotNull();
                    assertThat(new String(record.headers().lastHeader(
                            KafkaConventions.CONTRACT_VERSION_HEADER).value(),
                            StandardCharsets.UTF_8))
                            .isEqualTo(properties.getContractVersion());
                });
            }
        } finally {
            deleteOwnedOutput(ownedDirectory);
        }
    }

    @Test
    void closedBrokerFailsWithinTheSendTimeout() throws Exception {
        int closedPort;
        try (ServerSocket socket = new ServerSocket(0)) {
            closedPort = socket.getLocalPort();
        }
        String suffix = suffix();
        ConverterProperties properties = properties(suffix, false);
        properties.getKafka().setBootstrapServers("127.0.0.1:" + closedPort);
        properties.getKafka().setCreateTopics(false);
        properties.getKafka().setSendTimeoutMs(1_000);
        String signTopic = KafkaConventions.SIGN_TOPIC + suffix;
        try (AdminClient admin = KafkaClientFactory.createAdminClient(properties);
             KafkaProducer<String, byte[]> producer = KafkaClientFactory.createProducer(properties)) {
            long started = System.nanoTime();
            Throwable thrown = org.assertj.core.api.Assertions.catchThrowable(() ->
                    new PhasedPublisher(producer, admin, properties)
                            .publish(List.of(message(signTopic, 1, 1))));

            assertThat(thrown).isInstanceOf(PublishException.class);
            assertThat(((PublishException) thrown).deliveredMessages()).isZero();
            assertThat(TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - started))
                    .isLessThan(5_000);
        }
    }

    @Test
    void waitsForRealConsumerCommitBeforePublishingTheNextPhase() throws Exception {
        String suffix = suffix();
        ConverterProperties properties = properties(suffix, true);
        properties.getBarrier().setTimeoutS(20);
        properties.getBarrier().setPollIntervalMs(50);
        properties.getBarrier().setGroupIds(Map.of(
                "sign", "sign-" + suffix,
                "alert", "alert-" + suffix,
                "breach", "breach-" + suffix));
        String signTopic = KafkaConventions.SIGN_TOPIC + suffix;
        try (AdminClient admin = KafkaClientFactory.createAdminClient(properties);
             KafkaProducer<String, byte[]> producer = KafkaClientFactory.createProducer(properties)) {
            new TopicProvisioner().provision(admin, properties);
            for (String base : List.of(
                    KafkaConventions.SIGN_TOPIC,
                    KafkaConventions.ALERT_TOPIC,
                    KafkaConventions.BREACH_TOPIC)) {
                initializeZeroOffsets(
                        properties,
                        base + suffix,
                        properties.getBarrier().getGroupIds().get(groupFor(base)));
            }

            CountDownLatch consumerReady = new CountDownLatch(1);
            CountDownLatch firstPhaseObserved = new CountDownLatch(1);
            CountDownLatch allowCommit = new CountDownLatch(1);
            ExecutorService consumerExecutor = Executors.newSingleThreadExecutor();
            ExecutorService publisherExecutor = Executors.newSingleThreadExecutor();
            try {
                Future<?> consuming = consumerExecutor.submit(() -> {
                    try (KafkaConsumer<String, byte[]> consumer =
                                 consumer(properties, properties.getBarrier()
                                         .getGroupIds().get("sign"))) {
                        List<TopicPartition> partitions = topicPartitions(signTopic);
                        consumer.assign(partitions);
                        consumer.commitSync(zeroOffsets(partitions));
                        consumerReady.countDown();
                        AtomicInteger received = new AtomicInteger();
                        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(15);
                        while (received.get() < 2 && System.nanoTime() < deadline) {
                            received.addAndGet(consumer.poll(Duration.ofMillis(100)).count());
                            if (received.get() == 1) {
                                firstPhaseObserved.countDown();
                                if (!allowCommit.await(10, TimeUnit.SECONDS)) {
                                    throw new IllegalStateException(
                                            "Test did not release the consumer commit");
                                }
                            }
                            if (received.get() > 0) {
                                consumer.commitSync();
                            }
                        }
                        if (received.get() != 2) {
                            throw new IllegalStateException(
                                    "Consumer did not receive both phases");
                        }
                    } catch (InterruptedException exception) {
                        Thread.currentThread().interrupt();
                        throw new IllegalStateException(exception);
                    }
                });
                assertThat(consumerReady.await(10, TimeUnit.SECONDS)).isTrue();

                Future<Integer> publishing = publisherExecutor.submit(() ->
                        new PhasedPublisher(producer, admin, properties).publish(List.of(
                                message(signTopic, 1, 1),
                                message(signTopic, 2, 2))));
                assertThat(firstPhaseObserved.await(10, TimeUnit.SECONDS)).isTrue();
                assertThat(endOffset(admin, signTopic)).isEqualTo(1);

                allowCommit.countDown();
                assertThat(publishing.get(25, TimeUnit.SECONDS)).isEqualTo(2);
                consuming.get(10, TimeUnit.SECONDS);
                assertThat(endOffset(admin, signTopic)).isEqualTo(2);
            } finally {
                allowCommit.countDown();
                consumerExecutor.shutdownNow();
                publisherExecutor.shutdownNow();
            }
        }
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
            for (String base : List.of(
                    KafkaConventions.SIGN_TOPIC,
                    KafkaConventions.ALERT_TOPIC,
                    KafkaConventions.BREACH_TOPIC)) {
                initializeZeroOffsets(
                        properties,
                        base + suffix,
                        properties.getBarrier().getGroupIds().get(groupFor(base)));
            }

            Throwable thrown = org.assertj.core.api.Assertions.catchThrowable(() ->
                    new PhasedPublisher(producer, admin, properties).publish(List.of(
                            message(signTopic, 1, 1),
                            message(signTopic, 2, 2))));

            assertThat(thrown).isInstanceOf(BarrierTimeoutException.class);
            assertThat(((BarrierTimeoutException) thrown).deliveredMessages()).isEqualTo(1);
            assertThat(endOffset(admin, signTopic)).isEqualTo(1);
        }
    }

    private static ConverterProperties properties(String suffix, boolean barrierEnabled) {
        ConverterProperties properties = new ConverterProperties();
        properties.setLegacyDir(Path.of("data/legacy"));
        properties.getKafka().setBootstrapServers(BROKER.getBootstrapServers());
        properties.getKafka().setTopicSuffix(suffix);
        properties.getKafka().setCreateTopics(true);
        properties.getKafka().setPartitions(3);
        properties.getKafka().setSendTimeoutMs(15_000);
        properties.getBarrier().setEnabled(barrierEnabled);
        return properties;
    }

    private static String suffix() {
        return ".phase7-" + UUID.randomUUID().toString().replace("-", "");
    }

    private static PublishMessage message(String topic, int sequence, int phase) {
        ManifestEntry metadata = new ManifestEntry(
                sequence,
                topic,
                "phase7-message-" + sequence,
                SourceSystem.LEDGERONE,
                LocalDate.of(2026, 11, 2),
                phase,
                1,
                "phase7-event-" + sequence);
        return new PublishMessage(
                metadata,
                ("phase7-payload-" + sequence).getBytes(StandardCharsets.UTF_8));
    }

    private static List<ConsumerRecord<String, byte[]>> readAll(
            ConverterProperties properties, int expectedCount) {
        List<TopicPartition> partitions = new ArrayList<>();
        for (String base : List.of(
                KafkaConventions.SIGN_TOPIC,
                KafkaConventions.ALERT_TOPIC,
                KafkaConventions.BREACH_TOPIC)) {
            partitions.addAll(topicPartitions(base + properties.getKafka().getTopicSuffix()));
        }
        try (KafkaConsumer<String, byte[]> consumer = consumer(
                properties, "reader-" + suffix())) {
            consumer.assign(partitions);
            consumer.seekToBeginning(partitions);
            List<ConsumerRecord<String, byte[]>> received = new ArrayList<>();
            long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(20);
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

    private static List<TopicPartition> topicPartitions(String topic) {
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
            ConverterProperties properties,
            String topic,
            String groupId) {
        try (KafkaConsumer<String, byte[]> consumer = consumer(properties, groupId)) {
            List<TopicPartition> partitions = topicPartitions(topic);
            consumer.assign(partitions);
            consumer.commitSync(zeroOffsets(partitions));
        }
    }

    private static String groupFor(String topic) {
        if (topic.equals(KafkaConventions.SIGN_TOPIC)) {
            return "sign";
        }
        if (topic.equals(KafkaConventions.ALERT_TOPIC)) {
            return "alert";
        }
        return "breach";
    }

    private static long endOffset(AdminClient admin, String topic) throws Exception {
        Map<TopicPartition, OffsetSpec> requests = new HashMap<>();
        for (int partition = 0; partition < 3; partition++) {
            requests.put(new TopicPartition(topic, partition), OffsetSpec.latest());
        }
        return admin.listOffsets(requests).all().get(10, TimeUnit.SECONDS).values().stream()
                .mapToLong(info -> info.offset())
                .sum();
    }

    private void deleteOwnedOutput(Path root) throws Exception {
        if (!Files.exists(root)) {
            return;
        }
        java.nio.file.DirectoryNotEmptyException lastFailure = null;
        for (int attempt = 0; attempt < 5; attempt++) {
            try {
                deleteTreeOnce(root);
                return;
            } catch (java.nio.file.DirectoryNotEmptyException exception) {
                lastFailure = exception;
                Thread.sleep(100);
            }
        }
        System.err.println("Could not remove Phase 7 output " + root + ": "
                + lastFailure.getMessage());
    }

    private void deleteTreeOnce(Path root) throws Exception {
        List<Path> children;
        try (var entries = Files.newDirectoryStream(root)) {
            children = new ArrayList<>();
            for (Path entry : entries) {
                children.add(entry);
            }
        }
        for (Path child : children) {
            if (Files.isDirectory(child)) {
                deleteTreeOnce(child);
            } else {
                Files.delete(child);
            }
        }
        Files.delete(root);
    }
}

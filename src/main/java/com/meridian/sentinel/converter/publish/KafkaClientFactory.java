package com.meridian.sentinel.converter.publish;

import com.meridian.sentinel.converter.config.ConverterProperties;
import org.apache.kafka.clients.admin.AdminClient;
import org.apache.kafka.clients.producer.KafkaProducer;

import java.util.Properties;

public final class KafkaClientFactory {

    private KafkaClientFactory() {
    }

    public static AdminClient createAdminClient(ConverterProperties properties) {
        Properties config = new Properties();
        config.put("bootstrap.servers", properties.getKafka().getBootstrapServers());
        config.put("request.timeout.ms", timeoutMillis(properties));
        return AdminClient.create(config);
    }

    public static KafkaProducer<String, byte[]> createProducer(ConverterProperties properties) {
        Properties config = new Properties();
        config.put("bootstrap.servers", properties.getKafka().getBootstrapServers());
        config.put("acks", properties.getKafka().getAcks());
        config.put("enable.idempotence", true);
        config.put("key.serializer", "org.apache.kafka.common.serialization.StringSerializer");
        config.put("value.serializer", "org.apache.kafka.common.serialization.ByteArraySerializer");
        config.put("request.timeout.ms", timeoutMillis(properties));
        config.put("delivery.timeout.ms", timeoutMillis(properties));
        config.put("max.block.ms", timeoutMillis(properties));
        return new KafkaProducer<>(config);
    }

    private static int timeoutMillis(ConverterProperties properties) {
        long timeoutMs = properties.getKafka().getSendTimeoutMs();
        if (timeoutMs > Integer.MAX_VALUE) {
            throw new IllegalArgumentException(
                    "converter.kafka.send-timeout-ms exceeds Kafka's maximum timeout");
        }
        return (int) timeoutMs;
    }
}

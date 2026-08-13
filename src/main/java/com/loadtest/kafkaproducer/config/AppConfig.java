package com.loadtest.kafkaproducer.config;

import java.util.Properties;

import org.apache.kafka.clients.producer.ProducerConfig;
import com.itextos.beacon.commonlib.message.serialize.KeySerializer;
import com.itextos.beacon.commonlib.message.serialize.ValueSerializer;

public final class AppConfig {

    public final KafkaConfig kafka = new KafkaConfig();

    public Properties getProducerProperties() {

        Properties props = new Properties();

        props.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, kafka.bootstrapServers);
        props.put(ProducerConfig.ACKS_CONFIG, kafka.acks);
        props.put(ProducerConfig.ENABLE_IDEMPOTENCE_CONFIG, kafka.enableIdempotence);
        props.put(ProducerConfig.COMPRESSION_TYPE_CONFIG, kafka.compressionType);
        props.put(ProducerConfig.CLIENT_ID_CONFIG, kafka.clientId);
        props.put(ProducerConfig.RETRIES_CONFIG, kafka.retries);
        props.put(ProducerConfig.LINGER_MS_CONFIG, kafka.lingerMs);
        props.put(ProducerConfig.BATCH_SIZE_CONFIG, kafka.batchSize);
        props.put(ProducerConfig.BUFFER_MEMORY_CONFIG, kafka.bufferMemory);
        props.put(ProducerConfig.DELIVERY_TIMEOUT_MS_CONFIG, kafka.deliveryTimeoutMs);
        props.put(ProducerConfig.REQUEST_TIMEOUT_MS_CONFIG, kafka.requestTimeoutMs);
        props.put(ProducerConfig.MAX_IN_FLIGHT_REQUESTS_PER_CONNECTION, kafka.maxInFlightRequests);
        props.put(ProducerConfig.MAX_REQUEST_SIZE_CONFIG, kafka.maxRequestSize);
        props.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG,
                KeySerializer.class.getName());

        props.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG,
                ValueSerializer.class.getName());

        props.put(ProducerConfig.CONNECTIONS_MAX_IDLE_MS_CONFIG, 300000);

        props.put(ProducerConfig.METADATA_MAX_AGE_CONFIG, 300000);

        props.put(ProducerConfig.MAX_BLOCK_MS_CONFIG, 60000);

        props.put(ProducerConfig.SEND_BUFFER_CONFIG, 131072);

        props.put(ProducerConfig.RECEIVE_BUFFER_CONFIG, 131072);

//        props.put(ProducerConfig.BATCH_SIZE_CONFIG, 131072);          // 128 KB
//        props.put(ProducerConfig.BUFFER_MEMORY_CONFIG, 268435456L);   // 256 MB
//        props.put(ProducerConfig.LINGER_MS_CONFIG, 10);
        if (!kafka.additionalProducerProperties.isEmpty()) {
            props.putAll(kafka.additionalProducerProperties);
        }

        return props;
    }

    public static final class KafkaConfig {

        public final String bootstrapServers =
                getEnv("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092");

        public final String topic =
                getEnv("KAFKA_TOPIC", "load-test");

        public final String clientId =
                getEnv("KAFKA_CLIENT_ID", "load-test-producer");

        public final String acks =
                getEnv("KAFKA_ACKS", "1");

        public final boolean enableIdempotence =
                getEnvAsBoolean("KAFKA_ENABLE_IDEMPOTENCE", false);

        public final String compressionType =
                getEnv("KAFKA_COMPRESSION", "lz4");

        public final int retries =
                getEnvAsInt("KAFKA_RETRIES", Integer.MAX_VALUE);

        public final int lingerMs =
                getEnvAsInt("KAFKA_LINGER_MS", 5);

        public final int batchSize =
                getEnvAsInt("KAFKA_BATCH_SIZE", 65536);

        public final long bufferMemory =
                getEnvAsLong("KAFKA_BUFFER_MEMORY", 134217728L);

        public final int deliveryTimeoutMs =
                getEnvAsInt("KAFKA_DELIVERY_TIMEOUT_MS", 120000);

        public final int requestTimeoutMs =
                getEnvAsInt("KAFKA_REQUEST_TIMEOUT_MS", 30000);

        public final int maxInFlightRequests =
                getEnvAsInt("KAFKA_MAX_IN_FLIGHT", 5);

        public final int maxRequestSize =
                getEnvAsInt("KAFKA_MAX_REQUEST_SIZE", 1048576);

        public final int producerThreads =
                getEnvAsInt("PRODUCER_THREADS", 32);

        public final int tps =
                getEnvAsInt("TPS", 10000);

        public final long totalMessages =
                getEnvAsLong("TOTAL_MESSAGES", Long.MAX_VALUE);

        public final Properties additionalProducerProperties = new Properties();
    }

    private static String getEnv(String key, String defaultValue) {
        String value = System.getenv(key);
        return value == null || value.isBlank() ? defaultValue : value;
    }

    private static int getEnvAsInt(String key, int defaultValue) {
        String value = System.getenv(key);
        if (value == null || value.isBlank()) {
            return defaultValue;
        }

        try {
            return Integer.parseInt(value);
        } catch (Exception e) {
            return defaultValue;
        }
    }

    private static long getEnvAsLong(String key, long defaultValue) {
        String value = System.getenv(key);
        if (value == null || value.isBlank()) {
            return defaultValue;
        }

        try {
            return Long.parseLong(value);
        } catch (Exception e) {
            return defaultValue;
        }
    }

    private static boolean getEnvAsBoolean(String key, boolean defaultValue) {
        String value = System.getenv(key);
        if (value == null || value.isBlank()) {
            return defaultValue;
        }

        return Boolean.parseBoolean(value);
    }
}
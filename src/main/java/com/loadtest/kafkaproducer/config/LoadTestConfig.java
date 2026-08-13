package com.loadtest.kafkaproducer.config;

public final class LoadTestConfig {

    private LoadTestConfig() {}

    public static final String BOOTSTRAP_SERVERS =
            "172.25.1.10:9092";

    public static final String TOPIC =
            "carrier_handover";

    public static final int TPS =
            10000;

    public static final int PRODUCER_THREADS =
            32;

    public static final int MESSAGE_COUNT =
            5_000_000;

    public static final int BATCH_SIZE =
            65536;

    public static final int LINGER_MS =
            5;

    public static final String COMPRESSION =
            "lz4";

    public static final String ACKS =
            "1";
}
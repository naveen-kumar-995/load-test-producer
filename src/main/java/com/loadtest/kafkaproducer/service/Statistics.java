package com.loadtest.kafkaproducer.service;

import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.LongAdder;

public final class Statistics {

    /*
     * Number of message slots reserved by workers.
     *
     * This should eventually equal totalMessages
     * for a completed test.
     */
    private final LongAdder reserved =
            new LongAdder();

    /*
     * Number of records successfully handed to
     * KafkaProducer.send().
     */
    private final LongAdder sent =
            new LongAdder();

    /*
     * Number of records acknowledged successfully
     * by Kafka broker.
     */
    private final LongAdder success =
            new LongAdder();

    /*
     * Number of records failed by KafkaProducer.
     */
    private final LongAdder failure =
            new LongAdder();

    /*
     * Number of message generation/serialization failures.
     */
    private final LongAdder serializationFailure =
            new LongAdder();

    /*
     * Number of records currently waiting for
     * Kafka acknowledgement.
     */
    private final LongAdder inFlight =
            new LongAdder();

    /*
     * Total bytes handed to KafkaProducer.
     */
    private final LongAdder bytesSent =
            new LongAdder();

    /*
     * Lifecycle timestamps.
     */
    private final AtomicLong startTime =
            new AtomicLong();

    private final AtomicLong endTime =
            new AtomicLong();

    private final AtomicLong lastSuccessTime =
            new AtomicLong();

    private final AtomicLong lastFailureTime =
            new AtomicLong();

    /**
     * Mark one message as reserved.
     */
    public void incrementReserved() {
        reserved.increment();
    }

    /**
     * Mark one record as successfully handed to KafkaProducer.
     */
    public void incrementSent() {
        sent.increment();

        inFlight.increment();
    }

    /**
     * Mark one Kafka acknowledgement as successful.
     */
    public void incrementSuccess() {

        success.increment();

        /*
         * This record is no longer waiting for acknowledgement.
         */
        inFlight.decrement();

        lastSuccessTime.set(
                System.currentTimeMillis());
    }

    /**
     * Mark one Kafka send failure.
     */
    public void incrementFailure() {

        failure.increment();

        /*
         * Only decrement if the record had already
         * been counted as in-flight.
         */
        if (inFlight.sum() > 0) {
            inFlight.decrement();
        }

        lastFailureTime.set(
                System.currentTimeMillis());
    }

    /**
     * Mark message generation/serialization failure.
     */
    public void incrementSerializationFailure() {
        serializationFailure.increment();
    }

    /**
     * Add bytes handed to KafkaProducer.
     */
    public void addBytesSent(long bytes) {

        if (bytes > 0) {
            bytesSent.add(bytes);
        }
    }

    /**
     * Mark producer test start.
     */
    public void markStart() {

        startTime.compareAndSet(
                0,
                System.currentTimeMillis());
    }

    /**
     * Mark producer test end.
     */
    public void markEnd() {

        endTime.set(
                System.currentTimeMillis());
    }

    // --------------------------------------------------
    // Getters
    // --------------------------------------------------

    public long reservedCount() {
        return reserved.sum();
    }

    public long sentCount() {
        return sent.sum();
    }

    public long successCount() {
        return success.sum();
    }

    public long failureCount() {
        return failure.sum();
    }

    public long serializationFailureCount() {
        return serializationFailure.sum();
    }

    public long inFlightCount() {
        return Math.max(0, inFlight.sum());
    }

    public long bytesSent() {
        return bytesSent.sum();
    }

    public long startTime() {
        return startTime.get();
    }

    public long endTime() {
        return endTime.get();
    }

    public long lastSuccessTime() {
        return lastSuccessTime.get();
    }

    public long lastFailureTime() {
        return lastFailureTime.get();
    }

    /**
     * Returns elapsed test time in milliseconds.
     */
    public long elapsedMillis() {

        long start = startTime.get();

        if (start == 0) {
            return 0;
        }

        long end = endTime.get();

        if (end == 0) {
            end = System.currentTimeMillis();
        }

        return Math.max(0, end - start);
    }

    /**
     * Calculate actual successful throughput.
     */
    public double successTps() {

        long elapsed = elapsedMillis();

        if (elapsed <= 0) {
            return 0.0;
        }

        return successCount()
                * 1000.0
                / elapsed;
    }

    /**
     * Calculate producer send throughput.
     */
    public double sentTps() {

        long elapsed = elapsedMillis();

        if (elapsed <= 0) {
            return 0.0;
        }

        return sentCount()
                * 1000.0
                / elapsed;
    }

    /**
     * Reset statistics.
     *
     * Useful if you reuse the same Statistics instance.
     */
    public void reset() {

        reserved.reset();
        sent.reset();
        success.reset();
        failure.reset();
        serializationFailure.reset();
        inFlight.reset();
        bytesSent.reset();

        startTime.set(0);
        endTime.set(0);
        lastSuccessTime.set(0);
        lastFailureTime.set(0);
    }

    @Override
    public String toString() {

        return "Statistics{" +
                "reserved=" + reservedCount() +
                ", sent=" + sentCount() +
                ", success=" + successCount() +
                ", failure=" + failureCount() +
                ", serializationFailure=" +
                serializationFailureCount() +
                ", inFlight=" + inFlightCount() +
                ", bytesSent=" + bytesSent() +
                ", elapsedMillis=" + elapsedMillis() +
                ", sentTps=" + sentTps() +
                ", successTps=" + successTps() +
                '}';
    }
}
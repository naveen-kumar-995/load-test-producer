package com.loadtest.kafkaproducer.service;

import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.locks.LockSupport;

public final class TpsRateLimiter {

    private static final long NANOS_PER_SECOND = 1_000_000_000L;

    private final int maxTps;
    private final long intervalNanos;
    private final AtomicLong nextPermitNanos;

    public TpsRateLimiter(int maxTps) {

        if (maxTps <= 0) {
            throw new IllegalArgumentException(
                    "maxTps must be greater than zero: " + maxTps);
        }

        this.maxTps = maxTps;

        this.intervalNanos =
                NANOS_PER_SECOND / maxTps;

        this.nextPermitNanos =
                new AtomicLong(System.nanoTime());
    }

    public void acquire() {

        for (;;) {

            if (Thread.currentThread().isInterrupted()) {
                throw new IllegalStateException(
                        "Thread interrupted while waiting for TPS permit");
            }

            final long now = System.nanoTime();

            final long current =
                    nextPermitNanos.get();

            /*
             * If the limiter is behind real time,
             * start the schedule from now.
             */
            final long permitTime =
                    Math.max(current, now);

            final long next =
                    permitTime + intervalNanos;

            if (nextPermitNanos.compareAndSet(
                    current,
                    next)) {

                parkUntil(permitTime);

                return;
            }

            /*
             * Another worker won the CAS.
             *
             * Don't aggressively spin because there can be
             * many virtual-thread workers.
             */
            LockSupport.parkNanos(1_000L);
        }
    }

    private void parkUntil(long permitTime) {

        while (true) {

            final long remaining =
                    permitTime - System.nanoTime();

            if (remaining <= 0) {
                return;
            }

            LockSupport.parkNanos(remaining);
        }
    }

    public int getConfiguredTps() {
        return maxTps;
    }

    public long getIntervalNanos() {
        return intervalNanos;
    }
}
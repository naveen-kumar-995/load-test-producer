package com.loadtest.kafkaproducer.service;

import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;

import org.apache.kafka.clients.producer.KafkaProducer;

import com.loadtest.kafkaproducer.DTO.ProducerRequest;
import com.loadtest.kafkaproducer.config.AppConfig;
import com.loadtest.kafkaproducer.constants.ProducerStatus;
import com.loadtest.kafkaproducer.worker.ProducerWorker;

public final class ProducerSession {

    private final ProducerRequest request;

    private final ProducerService producer;

    private final ExecutorService executor;

    private final TpsRateLimiter rateLimiter;

    private final Statistics statistics;

    private final AtomicReference<ProducerStatus> status = new AtomicReference<>(ProducerStatus.NOT_RUNNING);

    private final AtomicInteger activeWorkers = new AtomicInteger();

    private final int workerCount;

    public ProducerSession(ProducerRequest request) {

        this.request = request;

        AppConfig config = new AppConfig();

        this.producer = new ProducerService(config);

        /*
         * Java 21 Virtual Thread executor.
         */
        this.executor = Executors.newVirtualThreadPerTaskExecutor();

        /*
         * One shared limiter for ALL workers.
         *
         * Example:
         *
         * 50 workers
         * 50,000 TPS
         *
         * Total = 50,000 TPS
         *
         * NOT:
         *
         * 50 x 50,000
         */
        this.rateLimiter = new TpsRateLimiter(request.getMaxTps());

        this.statistics = new Statistics();

        this.workerCount = request.getThreads();
    }

    /**
     * Starts this producer session.
     */
    public void start() {

        if (! status.compareAndSet(ProducerStatus.NOT_RUNNING, ProducerStatus.STARTING)) {
            throw new IllegalStateException("Producer session cannot be started. Current status=" + status.get());
        }

        try {

            /*
             * Start all workers.
             */
            for (int i = 0; i < workerCount; i++) {
                int workerId = i + 1;
                executor.submit(() -> runWorker(workerId));
            }

            status.set(ProducerStatus.RUNNING);
        } catch (Exception e) {
            status.set(ProducerStatus.FAILED);
            shutdownExecutor();
            throw new IllegalStateException("Failed to start producer session", e);
        }
    }

    /**
     * Executes one producer worker.
     */
    private void runWorker(int workerId) {

        activeWorkers.incrementAndGet();
        Thread.currentThread().setName("kafka-producer-worker-" + workerId);

        try {
            ProducerWorker worker = new ProducerWorker(producer, request, statistics, rateLimiter, status,new AtomicLong(), workerId);
            worker.run();
        } catch (Throwable e) {

            /*
             * Don't allow one worker exception to
             * silently disappear.
             */
            statistics.incrementFailure();

            /*
             * If the session is still running,
             * mark it failed.
             */
            status.compareAndSet(ProducerStatus.RUNNING, ProducerStatus.FAILED);

        } finally {

            int remaining = activeWorkers.decrementAndGet();

            /*
             * Last worker determines whether the
             * session completed naturally.
             */
            if (remaining == 0) {
                ProducerStatus current = status.get();
                if (current == ProducerStatus.RUNNING) {
                    status.compareAndSet(ProducerStatus.RUNNING, ProducerStatus.COMPLETED);
                    shutdownExecutor();
                }
            }
        }
    }

    /**
     * Gracefully stops the producer session.
     */
    public void stop() {

        ProducerStatus current = status.get();

        if (current == ProducerStatus.NOT_RUNNING || current == ProducerStatus.COMPLETED || current == ProducerStatus.FAILED) {
            return;
        }

        if (! status.compareAndSet(current, ProducerStatus.STOPPING)) {
            return;
        }

        try {
            /*
             * Interrupt virtual-thread workers.
             */
            executor.shutdownNow();
            /*
             * Give KafkaProducer a chance to send
             * already queued records.
             */
            producer.close();

        } catch (Exception e) {
            status.set(ProducerStatus.FAILED);
            throw e;
        } finally {
        }
    }

    /**
     * Shutdown executor.
     */
    private void shutdownExecutor() {
        executor.shutdown();
    }



    public boolean isRunning() {
        return status.get() == ProducerStatus.RUNNING || status.get() == ProducerStatus.STARTING;
    }

    public ProducerStatus status() {
        return status.get();
    }

    public Statistics statistics() {
        return statistics;
    }

    public ProducerRequest request() {
        return request;
    }

    public int getActiveWorkers() {
        return activeWorkers.get();
    }

    public int getWorkerCount() {
        return workerCount;
    }

    public int getConfiguredTps() {
        return rateLimiter.getConfiguredTps();
    }
}
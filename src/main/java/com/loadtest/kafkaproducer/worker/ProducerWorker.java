package com.loadtest.kafkaproducer.worker;

import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;

import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import com.loadtest.kafkaproducer.DTO.ProducerRequest;
import com.loadtest.kafkaproducer.constants.ProducerStatus;
import com.loadtest.kafkaproducer.service.MessageGenerator;
import com.loadtest.kafkaproducer.service.ProducerService;
import com.loadtest.kafkaproducer.service.Statistics;
import com.loadtest.kafkaproducer.service.TpsRateLimiter;

public final class ProducerWorker implements Runnable {

    private static final Logger log =
            LoggerFactory.getLogger(ProducerWorker.class);

    private final ProducerService producer;

    private final ProducerRequest request;

    private final Statistics statistics;

    private final TpsRateLimiter rateLimiter;

    private final AtomicReference<ProducerStatus> status;

    /*
     * Shared by ALL workers in the ProducerSession.
     *
     * This is not the number successfully sent.
     * It represents message slots reserved for production.
     */
    private final AtomicLong messageCounter;

    private final int workerId;

    public ProducerWorker(
            ProducerService producer,
            ProducerRequest request,
            Statistics statistics,
            TpsRateLimiter rateLimiter,
            AtomicReference<ProducerStatus> status,
            AtomicLong messageCounter,
            int workerId) {

        this.producer = producer;
        this.request = request;
        this.statistics = statistics;
        this.rateLimiter = rateLimiter;
        this.status = status;
        this.messageCounter = messageCounter;
        this.workerId = workerId;
    }

    @Override
    public void run() {

        Thread.currentThread().setName(
                "kafka-producer-worker-" + workerId);

        log.debug(
                "Producer worker started. workerId={}, topic={}, maxTps={}, totalMessages={}",
                workerId,
                request.getTopic(),
                request.getMaxTps(),
                request.getTotalMessages());

        try {

            while (isRunning()) {

                /*
                 * Reserve exactly one message slot.
                 *
                 * This MUST happen before generating/sending
                 * the message.
                 */
                if (!reserveMessage()) {
                    break;
                }

                /*
                 * Global TPS limit shared by all workers.
                 */
                rateLimiter.acquire();

                /*
                 * Stop could have happened while waiting
                 * for the rate limiter.
                 */
                if (!isRunning()) {
                    break;
                }

                ProducerRecord<Object, Object> record;

                try {

                    record = MessageGenerator.next(
                            request.getTopic(), request.getPayload());

                } catch (Exception e) {

                    statistics.incrementFailure();

                    log.error(
                            "Failed to generate message. workerId={}",
                            workerId,
                            e);

                    continue;
                }

                if (record == null) {

                    statistics.incrementFailure();

                    log.error(
                            "MessageGenerator returned null. workerId={}",
                            workerId);

                    continue;
                }

                send(record);
            }

        } catch (Throwable e) {

            /*
             * Do not allow worker exceptions to disappear.
             */
            statistics.incrementFailure();

            log.error(
                    "Producer worker failed. workerId={}",
                    workerId,
                    e);

            status.compareAndSet(
                    ProducerStatus.RUNNING,
                    ProducerStatus.FAILED);

        } finally {

            log.debug(
                    "Producer worker stopped. workerId={}",
                    workerId);
        }
    }

    /**
     * Atomically reserves one message slot.
     *
     * Example:
     *
     * totalMessages = 1,000,000
     *
     * Multiple virtual threads can call this method concurrently,
     * but only exactly 1,000,000 reservations are allowed.
     */
    private boolean reserveMessage() {

        final long totalMessages =
                request.getTotalMessages();

        while (true) {

            long current =
                    messageCounter.get();

            if (current >= totalMessages) {
                return false;
            }

            if (messageCounter.compareAndSet(
                    current,
                    current + 1)) {

                return true;
            }

            /*
             * Another worker changed the counter.
             * Retry.
             */
        }
    }

    /**
     * Sends the Kafka record asynchronously.
     *
     * KafkaProducer.send() does not block waiting for
     * the broker response.
     */
    private void send(
            ProducerRecord<Object, Object> record) {

        try {
            producer.send(record.topic() , null , record.value());
            /*
             * This represents a message successfully handed
             * to KafkaProducer's internal buffer.
             */
            statistics.incrementSent();

        } catch (Exception e) {
            statistics.incrementFailure();
            log.error("Kafka producer.send() failed. workerId={}, topic={}", workerId, record.topic(), e);
        }
    }

    private boolean isRunning() {

        return status.get() == ProducerStatus.RUNNING;
    }
}
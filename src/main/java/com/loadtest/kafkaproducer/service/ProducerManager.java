package com.loadtest.kafkaproducer.service;

import java.util.concurrent.locks.ReentrantLock;

import com.itextos.beacon.commonlib.message.ProducerRequest;
import com.itextos.beacon.commonlib.constants.ProducerStatus;

public final class ProducerManager {

    private final ReentrantLock lifecycleLock =
            new ReentrantLock();

    private volatile ProducerSession currentSession;


    private static class SingletonHolder
    {

        @SuppressWarnings("synthetic-access")
        static final ProducerManager INSTANCE = new ProducerManager();

    }

    public static ProducerManager getInstance()
    {
        return SingletonHolder.INSTANCE;
    }

    /**
     * Starts a new producer session.
     *
     * Only one producer session can be active at a time.
     */
    public void start(ProducerRequest request) {

        if (request == null) {
            throw new IllegalArgumentException(
                    "ProducerRequest must not be null");
        }

        validateRequest(request);

        lifecycleLock.lock();

        try {

            ProducerSession existingSession =
                    currentSession;

            if (existingSession != null
                    && existingSession.isRunning()) {

                throw new IllegalStateException(
                        "Producer is already running");
            }

            /*
             * If the previous session finished by itself,
             * remove its reference before creating a new one.
             */
            currentSession = null;

            ProducerSession newSession =
                    new ProducerSession(request);

            try {

                newSession.start();

                /*
                 * Publish the fully started session.
                 */
                currentSession = newSession;

            } catch (Exception e) {

                /*
                 * Session failed during startup.
                 * Make sure resources are released.
                 */
                try {
                    newSession.stop();
                } catch (Exception stopException) {
                    e.addSuppressed(stopException);
                }

                throw new IllegalStateException(
                        "Failed to start producer session",
                        e);
            }

        } finally {

            lifecycleLock.unlock();
        }
    }

    /**
     * Stops the currently running producer session.
     *
     * Safe to call multiple times.
     */
    public void stop() {

        lifecycleLock.lock();

        try {

            ProducerSession session =
                    currentSession;

            if (session == null) {
                return;
            }

            try {

                session.stop();

            } finally {

                /*
                 * Always remove the reference even if
                 * session.stop() throws an exception.
                 */
                currentSession = null;
            }

        } finally {

            lifecycleLock.unlock();
        }
    }

    /**
     * Returns the current producer status.
     */
    public ProducerStatus status() {

        ProducerSession session =
                currentSession;

        if (session == null) {
            return ProducerStatus.NOT_RUNNING;
        }

        return session.status();
    }

    /**
     * Returns the currently active session.
     *
     * Primarily useful for status/metrics APIs.
     */
    public ProducerSession getCurrentSession() {
        return currentSession;
    }

    /**
     * Indicates whether a producer session is currently running.
     */
    public boolean isRunning() {

        ProducerSession session =
                currentSession;

        return session != null
                && session.isRunning();
    }

    private static void validateRequest(
            ProducerRequest request) {

        if (request.getTopic() == null
                || request.getTopic().isBlank()) {

            throw new IllegalArgumentException(
                    "Kafka topic must not be blank");
        }

        if (request.getTotalMessages() <= 0) {

            throw new IllegalArgumentException(
                    "totalMessages must be greater than zero");
        }

        if (request.getMaxTps() <= 0) {

            throw new IllegalArgumentException(
                    "maxTps must be greater than zero");
        }

        if (request.getThreads() <= 0) {

            throw new IllegalArgumentException(
                    "threads must be greater than zero");
        }

        if (request.getPayload() == null) {

            throw new IllegalArgumentException(
                    "payload must not be null");
        }
    }


}
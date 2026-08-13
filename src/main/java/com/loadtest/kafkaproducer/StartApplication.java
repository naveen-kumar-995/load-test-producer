package com.loadtest.kafkaproducer;



import java.io.IOException;
import java.util.concurrent.CountDownLatch;

import com.loadtest.kafkaproducer.service.ProducerAdminServer;

public final class StartApplication {

    public static void main(String[] args) throws Exception {

        System.out.println("Starting Kafka Load Test Producer...");

        int port = getPort();

        ProducerAdminServer server =
                new ProducerAdminServer(port);


        CountDownLatch shutdownLatch =
                new CountDownLatch(1);

        Runtime.getRuntime().addShutdownHook(
                new Thread(() -> {

                    System.out.println(
                            "Shutting down Kafka Load Test Producer...");

                    try {
                        server.stop();
                    } catch (Exception e) {
                        e.printStackTrace();
                    }
                    System.out.println("Shutdown completed.");
                }, "kafka-load-test-shutdown"));

        server.start();

        System.out.println(
                "Kafka Load Test Producer started on port "
                        + port);

        try {
            shutdownLatch.await();
        } catch (InterruptedException e) {
            /*
             * Restore interrupt status.
             */
            Thread.currentThread().interrupt();
            System.err.println("Main thread interrupted. Shutting down.");
        }

        System.out.println(
                "Main thread exiting.");
    }

    private static int getPort() {

        String value =
                System.getenv("ADMIN_PORT");

        if (value == null || value.isBlank()) {
            return 8085;
        }

        try {
            return Integer.parseInt(value);
        } catch (NumberFormatException e) {

            System.err.println(
                    "Invalid ADMIN_PORT='" + value
                            + "'. Using 8085.");

            return 8085;
        }
    }
}
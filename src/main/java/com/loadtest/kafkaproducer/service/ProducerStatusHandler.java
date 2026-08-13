package com.loadtest.kafkaproducer.service;

import java.io.IOException;
import java.nio.charset.StandardCharsets;

import com.sun.net.httpserver.HttpExchange;
import com.sun.net.httpserver.HttpHandler;

public final class ProducerStatusHandler
        implements HttpHandler {

    private static final ProducerManager PRODUCER_MANAGER =
            ProducerManager.getInstance();

    @Override
    public void handle(HttpExchange exchange)
            throws IOException {

        try {

            if (!"GET".equalsIgnoreCase(
                    exchange.getRequestMethod())) {

                exchange.getResponseHeaders()
                        .set("Allow", "GET");

                sendJson(
                        exchange,
                        405,
                        """
                        {
                          "status":"ERROR",
                          "message":"Method Not Allowed"
                        }
                        """);

                return;
            }

            ProducerSession session =
                    PRODUCER_MANAGER.getCurrentSession();

            /*
             * No session has ever been started or the
             * manager has no current session.
             */
            if (session == null) {

                sendJson(
                        exchange,
                        200,
                        """
                        {
                          "status":"NOT_RUNNING"
                        }
                        """);

                return;
            }

            Statistics statistics =
                    session.statistics();

            String response = """
                    {
                      "status":"%s",
                      "topic":"%s",
                      "configuredTps":%d,
                      "workerCount":%d,
                      "activeWorkers":%d,
                      "totalMessages":%d,
                      "reserved":%d,
                      "sent":%d,
                      "success":%d,
                      "failure":%d,
                      "serializationFailure":%d,
                      "inFlight":%d,
                      "bytesSent":%d,
                      "elapsedMillis":%d,
                      "sentTps":%.2f,
                      "successTps":%.2f
                    }
                    """.formatted(
                    session.status(),

                    escapeJson(
                            session.request().getTopic()),

                    session.getConfiguredTps(),

                    session.getWorkerCount(),

                    session.getActiveWorkers(),

                    session.request().getTotalMessages(),

                    statistics.reservedCount(),

                    statistics.sentCount(),

                    statistics.successCount(),

                    statistics.failureCount(),

                    statistics.serializationFailureCount(),

                    statistics.inFlightCount(),

                    statistics.bytesSent(),

                    statistics.elapsedMillis(),

                    statistics.sentTps(),

                    statistics.successTps());

            sendJson(
                    exchange,
                    200,
                    response);

        } finally {

            exchange.close();
        }
    }

    private static void sendJson(
            HttpExchange exchange,
            int status,
            String body) throws IOException {

        byte[] response =
                body.getBytes(StandardCharsets.UTF_8);

        exchange.getResponseHeaders()
                .set(
                        "Content-Type",
                        "application/json; charset=UTF-8");

        exchange.sendResponseHeaders(
                status,
                response.length);

        try (var outputStream =
                     exchange.getResponseBody()) {

            outputStream.write(response);
        }
    }

    private static String escapeJson(
            String value) {

        if (value == null) {
            return "";
        }

        return value
                .replace("\\", "\\\\")
                .replace("\"", "\\\"")
                .replace("\n", "\\n")
                .replace("\r", "\\r")
                .replace("\t", "\\t");
    }
}
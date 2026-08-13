package com.loadtest.kafkaproducer.service;

import java.io.IOException;
import java.nio.charset.StandardCharsets;

import com.sun.net.httpserver.HttpExchange;
import com.sun.net.httpserver.HttpHandler;

public final class ProducerStopHandler implements HttpHandler {

    private static final ProducerManager PRODUCER_MANAGER =
            ProducerManager.getInstance();

    @Override
    public void handle(HttpExchange exchange) throws IOException {

        try {

            if (!"POST".equalsIgnoreCase(
                    exchange.getRequestMethod())) {

                exchange.getResponseHeaders()
                        .set("Allow", "POST");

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

            if (!PRODUCER_MANAGER.isRunning()) {

                sendJson(
                        exchange,
                        409,
                        """
                        {
                          "status":"ERROR",
                          "message":"Producer is not running"
                        }
                        """);

                return;
            }

            try {

                PRODUCER_MANAGER.stop();

                sendJson(
                        exchange,
                        200,
                        """
                        {
                          "status":"SUCCESS",
                          "message":"Producer stop initiated"
                        }
                        """);

            } catch (Exception e) {

                sendJson(
                        exchange,
                        500,
                        """
                        {
                          "status":"ERROR",
                          "message":"Failed to stop producer"
                        }
                        """);
            }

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
}
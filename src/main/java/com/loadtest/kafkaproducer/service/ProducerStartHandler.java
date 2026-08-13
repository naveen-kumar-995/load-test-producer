package com.loadtest.kafkaproducer.service;

import java.io.IOException;
import java.nio.charset.StandardCharsets;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.itextos.beacon.commonlib.message.ProducerRequest;
import com.sun.net.httpserver.HttpExchange;
import com.sun.net.httpserver.HttpHandler;

public final class ProducerStartHandler implements HttpHandler {

    private static final ObjectMapper OBJECT_MAPPER =
            new ObjectMapper();

    private static final ProducerManager PRODUCER_MANAGER =
            ProducerManager.getInstance();

    private static String errorResponse(
            String message,
            String detail) {

        return """
                {
                  "status":"ERROR",
                  "message":"%s",
                  "detail":"%s"
                }
                """.formatted(
                escapeJson(message),
                escapeJson(
                        detail == null
                                ? ""
                                : detail));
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

    private static String escapeJson(String value) {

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

    @Override
    public void handle(HttpExchange exchange) throws IOException {

        try {

            if (! "POST".equalsIgnoreCase(exchange.getRequestMethod())) {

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

            String body;

            try {

                body = new String(
                        exchange.getRequestBody().readAllBytes(),
                        StandardCharsets.UTF_8);

            } finally {

                exchange.getRequestBody().close();
            }

            if (body.isBlank()) {

                sendJson(
                        exchange,
                        400,
                        """
                                {
                                  "status":"ERROR",
                                  "message":"Request body must not be empty"
                                }
                                """);

                return;
            }

            final ProducerRequest request;

            try {

                request =
                        OBJECT_MAPPER.readValue(
                                body,
                                ProducerRequest.class);

            } catch (JsonProcessingException e) {

                sendJson(
                        exchange,
                        400,
                        """
                                {
                                  "status":"ERROR",
                                  "message":"Invalid JSON request"
                                }
                                """);

                return;
            }

            if (request == null) {

                sendJson(
                        exchange,
                        400,
                        """
                                {
                                  "status":"ERROR",
                                  "message":"Invalid producer request"
                                }
                                """);

                return;
            }

            try {

                PRODUCER_MANAGER.start(request);

                sendJson(
                        exchange,
                        200,
                        """
                                {
                                  "status":"SUCCESS",
                                  "message":"Producer started successfully"
                                }
                                """);

            } catch (IllegalArgumentException e) {

                sendJson(
                        exchange,
                        400,
                        errorResponse(
                                "Invalid producer configuration",
                                e.getMessage()));

            } catch (IllegalStateException e) {

                /*
                 * Example:
                 *
                 * Producer already running
                 */
                sendJson(
                        exchange,
                        409,
                        errorResponse(
                                "Producer cannot be started",
                                e.getMessage()));

            } catch (Exception e) {

                sendJson(
                        exchange,
                        500,
                        """
                                {
                                  "status":"ERROR",
                                  "message":"Failed to start producer"
                                }
                                """);
            }

        } catch (Exception e) {

            /*
             * Last-resort protection for the HTTP handler.
             */
            sendJson(
                    exchange,
                    500,
                    """
                            {
                              "status":"ERROR",
                              "message":"Internal server error"
                            }
                            """);

        } finally {

            exchange.close();
        }
    }
}
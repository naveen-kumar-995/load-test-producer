package com.loadtest.kafkaproducer.service;
import java.io.IOException;
import java.net.InetSocketAddress;
import java.util.concurrent.Executors;

import com.sun.net.httpserver.HttpServer;

public final class ProducerAdminServer {

    private final HttpServer server;

    public ProducerAdminServer(int port)
            throws IOException {

        server = HttpServer.create(
                new InetSocketAddress(port),
                0);

        /*
         * Producer APIs
         */
        server.createContext(
                "/producer/start",
                new ProducerStartHandler());

        server.createContext(
                "/producer/stop",
                new ProducerStopHandler());

        server.createContext(
                "/producer/status",
                new ProducerStatusHandler());

        /*
         * Virtual-thread executor.
         *
         * HTTP request handling does not share
         * the Kafka producer workers.
         */
        server.setExecutor(
                Executors.newVirtualThreadPerTaskExecutor());
    }

    public void start() {

        server.start();
    }

    public void stop() {

        server.stop(1);
    }
}


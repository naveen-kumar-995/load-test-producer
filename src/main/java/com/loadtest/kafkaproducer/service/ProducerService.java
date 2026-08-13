package com.loadtest.kafkaproducer.service;


import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import com.loadtest.kafkaproducer.config.AppConfig;


public class ProducerService implements AutoCloseable {
    private static final Logger log = LoggerFactory.getLogger(ProducerService.class);
    private final KafkaProducer<String, Object> producer;

    public ProducerService(AppConfig config) {
        // ensureTopicsExist(config);
        this.producer = new KafkaProducer<>(config.getProducerProperties());
    }



    public void send(String topic, String key, Object value) {

        producer.send(new ProducerRecord<>(topic, key, value), (md, ex) -> {
            if (ex != null)
                log.error("Produce failed", ex);
        });
    }


    @Override
    public void close() {
        producer.close();
    }

    public KafkaProducer<String, Object> getKafkaProducer() {
        return producer;
    }
}
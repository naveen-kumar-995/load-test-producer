package com.loadtest.kafkaproducer.service;

import java.util.concurrent.atomic.AtomicLong;

import org.apache.kafka.clients.producer.ProducerRecord;
import com.itextos.beacon.commonlib.message.MessagePart;
import com.itextos.beacon.commonlib.message.MessageRequest;
import com.itextos.beacon.commonlib.constants.MiddlewareConstant;

public final class MessageGenerator {

    private static final AtomicLong COUNTER =
            new AtomicLong();

    public static ProducerRecord<Object,Object> next(
            String topic, String payload) throws Exception {


        MessageRequest messageRequest = new MessageRequest(payload);


        messageRequest.setBaseMessageId(generateMessageId());
        messageRequest.setFileId(generateMessageId());

        for(MessagePart messagePart : messageRequest.getMessageParts())
        {
            String msg_id = generateMessageId();
            messagePart.putValueExt(MiddlewareConstant.MW_MESSAGE_ID, msg_id);
        }

        return new ProducerRecord<>(
                topic,
                null,
                messageRequest);
    }

    /**
     * Generates a 24-digit numeric message ID.
     *
     * Example:
     *
     * 177321311533847323023304
     */
    private static String generateMessageId() {

        long sequence =
                COUNTER.incrementAndGet() % 1_000_000L;

        long timestamp =
                System.currentTimeMillis();

        /*
         * timestamp = 13 digits
         * sequence  = 6 digits
         *
         * 13 + 6 = 19 digits
         *
         * Add a 5-digit process/component prefix
         * to make the complete ID 24 digits.
         */
        long prefix = 12345L;

        return String.format(
                "%05d%013d%06d",
                prefix,
                timestamp,
                sequence);
    }

}
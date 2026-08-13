package com.itextos.beacon.commonlib.message;
public class ProducerRequest {

    private String topic;

    private String payload;

    private long totalMessages;

    public String getTopic() {
        return topic;
    }

    public void setTopic(String topic) {
        this.topic = topic;
    }

    public String getPayload() {
        return payload;
    }

    public void setPayload(String payload) {
        this.payload = payload;
    }

    public long getTotalMessages() {
        return totalMessages;
    }

    public void setTotalMessages(long totalMessages) {
        this.totalMessages = totalMessages;
    }

    public int getMaxTps() {
        return maxTps;
    }

    public void setMaxTps(int maxTps) {
        this.maxTps = maxTps;
    }

    public int getThreads() {
        return threads;
    }

    public void setThreads(int threads) {
        this.threads = threads;
    }

    private int maxTps;

    private int threads;

    public ProducerRequest(String topic, String payload, long totalMessages, int maxTps, int threads) {
        this.topic = topic;
        this.payload = payload;
        this.totalMessages = totalMessages;
        this.maxTps = maxTps;
        this.threads = threads;
    }

    public ProducerRequest() {

    }
// getters/setters

}
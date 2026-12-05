package com.itextos.beacon.commonlib.message;
public class ProducerRequest {

    private String topic;
    private String payload;
    private long totalMessages;
    private String objectType;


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

    public String getObjectType() {
        return objectType;
    }

    public void setObjectType(String objectType) {
        this.objectType = objectType;
    }


    public ProducerRequest(String topic, String payload, long totalMessages, int maxTps, int threads, String objectType) {
        this.topic = topic;
        this.payload = payload;
        this.totalMessages = totalMessages;
        this.maxTps = maxTps;
        this.threads = threads;
        this.objectType = objectType;
    }

    public ProducerRequest() {

    }
// getters/setters

}
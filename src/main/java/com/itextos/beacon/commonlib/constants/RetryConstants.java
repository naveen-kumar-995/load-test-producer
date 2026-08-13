package com.itextos.beacon.commonlib.constants;

public class RetryConstants {

    private RetryConstants() {} // Prevent instantiation

    // Delays
    public static final long DELAY_BUFFER_FULL = 10;
    public static final long DELAY_CIRCUIT_OPEN = 30;
    public static final long DELAY_HTTP_ERR = 60;
    public static final long DELAY_PROCESSOR_ERR = 30;
    public static final long MAX_JITTER_SECONDS = 15;

    // Failure Reasons
    public static final String REASON_BUFFER_FULL = "BUFFER_FULL";
    public static final String REASON_CIRCUIT_OPEN = "CIRCUIT_OPEN";
    public static final String REASON_HTTP_ERR = "HTTP_ERR";
    public static final String REASON_PROCESSOR_ERR = "PROCESSOR_ERR";
}

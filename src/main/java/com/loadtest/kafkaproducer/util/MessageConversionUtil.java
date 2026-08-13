package com.loadtest.kafkaproducer.util;


import java.nio.charset.StandardCharsets;
import java.util.HexFormat;

/**
 * MessageConversionUtil
 *
 *  - String ↔ Hex conversions
 *  - UTF-8 / UTF-16 encoding support
 *  - CPaaS safe message processing
 *  - SMPP UCS2 compatibility
 *
 * Uses Java 17+ HexFormat for performance.
 */
public final class MessageConversionUtil {

    private static final HexFormat HEX = HexFormat.of().withUpperCase();

    private MessageConversionUtil() {}

    // ================================================================
    // =====================  STRING → HEX  ============================
    // ================================================================

    /**
     * Convert String to UTF-8 Hex.
     */
    public static String stringToUtf8Hex(String input) {
        if (input == null || input.isEmpty()) return input;
        byte[] bytes = input.getBytes(StandardCharsets.UTF_8);
        return HEX.formatHex(bytes);
    }

    /**
     * Convert String to UTF-16BE Hex (SMPP UCS2 compatible).
     */
    public static String stringToUtf16Hex(String input) {
        if (input == null || input.isEmpty()) return input;
        byte[] bytes = input.getBytes(StandardCharsets.UTF_16BE);
        return HEX.formatHex(bytes);
    }

    // ================================================================
    // =====================  HEX → STRING  ============================
    // ================================================================

    /**
     * Decode UTF-8 Hex to String.
     */
    public static String utf8HexToString(String hex) {
        byte[] bytes = decodeHex(hex);
        return new String(bytes, StandardCharsets.UTF_8);
    }

    /**
     * Decode UTF-16BE Hex to String (SMPP UCS2).
     */
    public static String utf16HexToString(String hex) {
        byte[] bytes = decodeHex(hex);
        return new String(bytes, StandardCharsets.UTF_16BE);
    }

    // ================================================================
    // =====================  VALIDATION  ==============================
    // ================================================================

    /**
     * Validates if string contains only hex characters.
     */
    public static boolean isValidHex(String hex) {
        if (hex == null || hex.isEmpty()) return false;
        return hex.length() % 2 == 0 &&
                hex.chars().allMatch(c ->
                        (c >= '0' && c <= '9') ||
                                (c >= 'A' && c <= 'F') ||
                                (c >= 'a' && c <= 'f'));
    }

    // ================================================================
    // =====================  INTERNAL UTIL  ===========================
    // ================================================================

    private static byte[] decodeHex(String hex) {
        if (!isValidHex(hex)) {
            throw new IllegalArgumentException("Invalid hex input");
        }
        return HEX.parseHex(hex);
    }
}

package com.loadtest.kafkaproducer.util;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

public class InmemoryKeyUtil {

    private static final Logger logger = LoggerFactory.getLogger(InmemoryKeyUtil.class);

    // Safety Limit: 2^60 - 1 is the maximum value we can store in 60 bits.
    // This allows for numeric IDs up to 18 digits (1,152,921,504,606,846,975).
    private static final long MAX_ID_VALUE = 1152921504606846975L;

    /**
     * Packs a numeric string (like a mobile number) and a type ID into a single long.
     * * Logic:
     * 1. Parse the numeric string to a long.
     * 2. Shift the long 4 bits to the left (creating 4 empty slots at the end).
     * 3. Place the 'type' (0-15) into those 4 empty slots using OR.
     * * @param aNumericId The mobile number string (e.g., "919876543210").
     * @param aType The message type (e.g., "1" for txn, "2" for promo).
     * @return A packed long key, or -1L if the input is invalid.
     */
    public static long pack(String aNumericId, String aType) {
        if (aNumericId == null || aType == null) {
            return -1L;
        }

        try {
            // 1. Sanitize: Remove non-numeric characters (like '+', ' ', '-')
            // This handles "+91 987..." cases gracefully.
            String cleanedId = aNumericId.replaceAll("[^0-9]", "");

            if (cleanedId.isEmpty()) {
                return -1L;
            }

            long id = Long.parseLong(cleanedId);

            // 2. Safety Check: Ensure ID fits in 60 bits
            if (id > MAX_ID_VALUE || id < 0) {
                if (logger.isDebugEnabled()) {
                    logger.debug("ID {} exceeds 60-bit capacity. Cannot pack.", aNumericId);
                }
                return -1L;
            }

            int type = Integer.parseInt(aType);

            // 3. Bit-Packing Logic
            // (id << 4) moves the number left to make room.
            // (type & 0x0F) ensures we only take the last 4 bits of the type (0-15).
            return (id << 4) | (type & 0x0F);

        } catch (NumberFormatException e) {
            // Log only if necessary to avoid spamming logs for bad data
            if (logger.isDebugEnabled()) {
                logger.debug("Invalid number format for packing: ID={}, Type={}", aNumericId, aType);
            }
            return -1L;
        }
    }

    /**
     * Helper to unpack the ID (Mobile Number) from a packed key.
     * @param aPackedKey The packed long key.
     * @return The original numeric ID (e.g., 919876543210).
     */
    public static long unpackId(long aPackedKey) {
        // Shift right by 4 to remove the type and restore the original number
        return aPackedKey >>> 4;
    }

    /**
     * Helper to unpack the Type from a packed key.
     * @param aPackedKey The packed long key.
     * @return The type ID (e.g., 1 or 2).
     */
    public static int unpackType(long aPackedKey) {
        // Mask with 15 (binary 1111) to get just the last 4 bits
        return (int) (aPackedKey & 0x0F);
    }
}

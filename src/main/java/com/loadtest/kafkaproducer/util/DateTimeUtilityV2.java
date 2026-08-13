package com.loadtest.kafkaproducer.util;

import java.time.Instant;
import java.time.LocalDate;
import java.time.LocalDateTime;
import java.time.ZoneId;
import java.time.ZoneOffset;
import java.time.ZonedDateTime;
import java.time.format.DateTimeFormatter;
import java.util.Date;
import java.util.TimeZone;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentMap;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import com.itextos.beacon.commonlib.constants.DateTimeFormat;


public class DateTimeUtilityV2 {

    private static final Logger log = LoggerFactory.getLogger(DateTimeUtilityV2.class);

    private static final ConcurrentMap<DateTimeFormat, DateTimeFormatter> FORMATTERS =
            new ConcurrentHashMap<>();

    private static DateTimeFormatter formatter(DateTimeFormat format) {
        return FORMATTERS.computeIfAbsent(
                format,
                f -> DateTimeFormatter.ofPattern(f.getFormat()));
    }

    public static Date getDateFromString(
            String value,
            DateTimeFormat format) {

        return getDateFromString(value, format, null);
    }

    public static Date getDateFromString(
            String value,
            DateTimeFormat format,
            TimeZone zone) {

        if (value == null || value.isBlank()) {
            return null;
        }

        try {

            ZoneId zoneId = zone == null
                    ? ZoneId.systemDefault()
                    : zone.toZoneId();

            LocalDateTime dateTime =
                    LocalDateTime.parse(value, formatter(format));

            return Date.from(dateTime.atZone(zoneId).toInstant());

        } catch (Exception ex) {

            try {
                return new Date(Long.parseLong(value));
            } catch (Exception ignore) {
                log.warn("Unable to parse date [{}]", value, ex);
                return null;
            }
        }
    }

    public static String getFormattedCurrentDateTime(
            DateTimeFormat format) {

        return getFormattedDateTime(
                new Date(),
                format);
    }

    public static String getFormattedDateTime(
            long millis,
            DateTimeFormat format) {

        return getFormattedDateTime(
                new Date(millis),
                format);
    }

    public static String getFormattedDateTime(
            Date date,
            DateTimeFormat format) {

        return getFormattedDateTime(
                date,
                format,
                null);
    }

    public static String getFormattedDateTime(
            Date date,
            DateTimeFormat format,
            TimeZone zone) {

        if (date == null) {
            return null;
        }

        try {

            ZoneId zoneId =
                    zone == null
                            ? ZoneId.systemDefault()
                            : zone.toZoneId();

            return formatter(format)
                    .withZone(zoneId)
                    .format(date.toInstant());

        } catch (Exception ex) {

            log.warn("Unable to format date {}", date, ex);
            return null;
        }
    }

    public static Date getCurrentDateWithoutTime() {

        return Date.from(
                LocalDate.now()
                        .atStartOfDay(ZoneId.systemDefault())
                        .toInstant());
    }

    public static long getCurrentTimeInMillis() {
        return System.currentTimeMillis();
    }

    public static long getCurrentTimeInNanos() {
        return System.nanoTime();
    }

    public static double getTimeDifferenceInMillisFromNanoSecond(
            long start) {

        return (System.nanoTime() - start) / 1_000_000d;
    }

    public static double getTimeDifferenceInSecondsFromNanoSecond(
            long start) {

        return (System.nanoTime() - start) / 1_000_000_000d;
    }


    public static Instant now() {
        return Instant.now();
    }

    public static LocalDate today() {
        return LocalDate.now();
    }

    public static LocalDateTime nowDateTime() {
        return LocalDateTime.now();
    }

    public static ZonedDateTime nowUtc() {
        return ZonedDateTime.now(ZoneOffset.UTC);
    }

    public static Instant toInstant(Date date) {
        return date == null ? null : date.toInstant();
    }

    public static Date toDate(Instant instant) {
        return instant == null ? null : Date.from(instant);
    }

}

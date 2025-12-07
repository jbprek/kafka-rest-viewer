package com.example.kafkaavrorest.model;

import java.time.Instant;
import java.time.ZoneOffset;
import java.time.format.DateTimeFormatter;

public record MessageInfo(
    String topic,
    int partition,
    long offset,
    String payload,
    String timestamp
) {
    private static final DateTimeFormatter ISO_FORMATTER =
        DateTimeFormatter.ISO_INSTANT.withZone(ZoneOffset.UTC);

    public static MessageInfo create(String topic, int partition, long offset, String payload, long timestampMs) {
        String isoTimestamp = ISO_FORMATTER.format(Instant.ofEpochMilli(timestampMs));
        return new MessageInfo(topic, partition, offset, payload, isoTimestamp);
    }
}

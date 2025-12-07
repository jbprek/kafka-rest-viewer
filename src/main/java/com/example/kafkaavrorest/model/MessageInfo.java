package com.example.kafkaavrorest.model;

public record MessageInfo(
    String topic,
    int partition,
    long offset,
    String payload,
    long timestamp
) {}
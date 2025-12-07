package com.example.kafkaavrorest.util;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ArrayNode;
import com.fasterxml.jackson.databind.node.ObjectNode;
import org.apache.avro.generic.GenericRecord;
import org.apache.avro.util.Utf8;

import java.math.BigDecimal;
import java.nio.ByteBuffer;
import java.util.List;
import java.util.Map;

/**
 * Converts Avro GenericRecord to JSON string compatible with avro-tools tojson.
 * Handles logical types (decimal, date, timestamp) properly.
 */
public class AvroToJsonConverter {
    private AvroToJsonConverter() {
        // Utility class
    }

    private static final ObjectMapper mapper = new ObjectMapper();

    public static String convert(GenericRecord entry) {
        try {
            ObjectNode jsonNode = convertRecord(entry);
            return mapper.writeValueAsString(jsonNode);
        } catch (Exception e) {
            throw new RuntimeException("Failed to convert Avro to JSON", e);
        }
    }

    private static ObjectNode convertRecord(GenericRecord entry) {
        ObjectNode node = mapper.createObjectNode();
        entry.getSchema().getFields().forEach(field -> {
            Object value = entry.get(field.name());
            node.set(field.name(), convertValue(value));
        });
        return node;
    }

    private static com.fasterxml.jackson.databind.JsonNode convertValue(Object value) {
        if (value == null) {
            return mapper.nullNode();
        }

        // Handle Avro-specific types
        if (value instanceof Utf8) {
            return mapper.valueToTree(value.toString());
        }

        if (value instanceof GenericRecord) {
            return convertRecord((GenericRecord) value);
        }

        if (value instanceof List<?>) {
            ArrayNode arrayNode = mapper.createArrayNode();
            ((List<?>) value).forEach(item -> arrayNode.add(convertValue(item)));
            return arrayNode;
        }

        if (value instanceof Map<?, ?>) {
            ObjectNode mapNode = mapper.createObjectNode();
            ((Map<?, ?>) value).forEach((k, v) ->
                mapNode.set(k.toString(), convertValue(v))
            );
            return mapNode;
        }

        // Handle logical types
        if (value instanceof BigDecimal) {
            return mapper.valueToTree(value);
        }

        if (value instanceof ByteBuffer) {
            ByteBuffer buffer = (ByteBuffer) value;
            byte[] bytes = new byte[buffer.remaining()];
            buffer.get(bytes);
            return mapper.valueToTree(bytes);
        }

        // Default: use Jackson's conversion
        return mapper.valueToTree(value);
    }
}


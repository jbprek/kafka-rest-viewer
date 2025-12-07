package com.example.kafkaavrorest.util;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ArrayNode;
import com.fasterxml.jackson.databind.node.ObjectNode;
import org.apache.avro.Conversions;
import org.apache.avro.LogicalType;
import org.apache.avro.LogicalTypes;
import org.apache.avro.Schema;
import org.apache.avro.generic.GenericRecord;
import org.apache.avro.util.Utf8;

import java.math.BigDecimal;
import java.nio.ByteBuffer;
import java.time.Instant;
import java.time.LocalDate;
import java.time.ZoneOffset;
import java.time.format.DateTimeFormatter;
import java.util.List;
import java.util.Map;

/**
 * Converts Avro GenericRecord to JSON string compatible with avro-tools tojson.
 * Handles logical types (decimal, date, timestamp-millis, timestamp-micros) properly.
 * Outputs type specifiers for union types in format: {"type.logicalType": value}
 */
public class AvroToJsonConverter {
    private AvroToJsonConverter() {
        // Utility class
    }

    private static final ObjectMapper mapper = new ObjectMapper();
    private static final DateTimeFormatter ISO_TIMESTAMP = DateTimeFormatter.ISO_INSTANT.withZone(ZoneOffset.UTC);
    private static final Conversions.DecimalConversion DECIMAL_CONVERSION = new Conversions.DecimalConversion();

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
            node.set(field.name(), convertValue(value, field.schema()));
        });
        return node;
    }

    private static com.fasterxml.jackson.databind.JsonNode convertValue(Object value, Schema schema) {
        if (value == null) {
            return mapper.nullNode();
        }

        // Handle union types - wrap with type specifier
        if (schema.getType() == Schema.Type.UNION) {
            Schema actualSchema = getActualSchemaFromUnion(schema, value);
            String typeKey = getTypeKey(actualSchema);
            ObjectNode wrapper = mapper.createObjectNode();
            wrapper.set(typeKey, convertNonUnionValue(value, actualSchema));
            return wrapper;
        }

        return convertNonUnionValue(value, schema);
    }

    private static com.fasterxml.jackson.databind.JsonNode convertNonUnionValue(Object value, Schema schema) {
        if (value == null) {
            return mapper.nullNode();
        }

        // Check for logical types first
        LogicalType logicalType = schema.getLogicalType();
        if (logicalType != null) {
            return convertLogicalType(value, schema, logicalType);
        }

        // Handle Avro-specific types
        if (value instanceof Utf8) {
            return mapper.valueToTree(value.toString());
        }

        if (value instanceof GenericRecord genericRecord) {
            return convertRecord(genericRecord);
        }

        if (value instanceof List<?> list) {
            ArrayNode arrayNode = mapper.createArrayNode();
            Schema elementSchema = schema.getElementType();
            list.forEach(item -> arrayNode.add(convertValue(item, elementSchema)));
            return arrayNode;
        }

        if (value instanceof Map<?, ?> map) {
            ObjectNode mapNode = mapper.createObjectNode();
            Schema valueSchema = schema.getValueType();
            map.forEach((k, v) ->
                mapNode.set(k.toString(), convertValue(v, valueSchema))
            );
            return mapNode;
        }

        if (value instanceof ByteBuffer buffer) {
            // Non-logical type bytes - return as base64
            byte[] bytes = new byte[buffer.remaining()];
            buffer.duplicate().get(bytes);
            return mapper.valueToTree(java.util.Base64.getEncoder().encodeToString(bytes));
        }

        // Default: use Jackson's conversion
        return mapper.valueToTree(value);
    }

    private static String getTypeKey(Schema schema) {
        String baseType = schema.getType().getName().toLowerCase();
        LogicalType logicalType = schema.getLogicalType();

        if (logicalType != null) {
            return baseType + "." + logicalType.getName();
        }
        return baseType;
    }

    private static com.fasterxml.jackson.databind.JsonNode convertLogicalType(Object value, Schema schema, LogicalType logicalType) {
        String logicalTypeName = logicalType.getName();

        return switch (logicalTypeName) {
            case "date" -> {
                // Date is stored as int (days since epoch) - output as ISO timestamp at midnight UTC
                int days = (Integer) value;
                LocalDate date = LocalDate.ofEpochDay(days);
                Instant instant = date.atStartOfDay(ZoneOffset.UTC).toInstant();
                yield mapper.valueToTree(ISO_TIMESTAMP.format(instant));
            }
            case "timestamp-millis" -> {
                // Timestamp-millis is stored as long (milliseconds since epoch)
                long millis = (Long) value;
                Instant instant = Instant.ofEpochMilli(millis);
                yield mapper.valueToTree(ISO_TIMESTAMP.format(instant));
            }
            case "timestamp-micros" -> {
                // Timestamp-micros is stored as long (microseconds since epoch)
                long micros = (Long) value;
                Instant instant = Instant.ofEpochSecond(micros / 1_000_000, (micros % 1_000_000) * 1000);
                yield mapper.valueToTree(ISO_TIMESTAMP.format(instant));
            }
            case "decimal" -> {
                // Decimal is stored as ByteBuffer with precision and scale from schema
                // Output as "unscaledValue/scale" format
                if (value instanceof ByteBuffer buffer) {
                    LogicalTypes.Decimal decimalType = (LogicalTypes.Decimal) logicalType;
                    BigDecimal decimal = DECIMAL_CONVERSION.fromBytes(buffer.duplicate(), schema, decimalType);
                    String decimalStr = decimal.unscaledValue() + "/" + decimal.scale();
                    yield mapper.valueToTree(decimalStr);
                } else if (value instanceof BigDecimal bigDecimal) {
                    String decimalStr = bigDecimal.unscaledValue() + "/" + bigDecimal.scale();
                    yield mapper.valueToTree(decimalStr);
                }
                yield mapper.valueToTree(value);
            }
            case "time-millis" -> {
                // Time-millis is stored as int (milliseconds since midnight)
                int millis = (Integer) value;
                int hours = millis / 3600000;
                int minutes = (millis % 3600000) / 60000;
                int seconds = (millis % 60000) / 1000;
                int ms = millis % 1000;
                yield mapper.valueToTree(String.format("%02d:%02d:%02d.%03d", hours, minutes, seconds, ms));
            }
            case "time-micros" -> {
                // Time-micros is stored as long (microseconds since midnight)
                long micros = (Long) value;
                long hours = micros / 3600000000L;
                long minutes = (micros % 3600000000L) / 60000000L;
                long seconds = (micros % 60000000L) / 1000000L;
                long us = micros % 1000000L;
                yield mapper.valueToTree(String.format("%02d:%02d:%02d.%06d", hours, minutes, seconds, us));
            }
            case "uuid" -> {
                yield mapper.valueToTree(value.toString());
            }
            default -> {
                // Unknown logical type, use default conversion
                yield mapper.valueToTree(value);
            }
        };
    }

    private static Schema getActualSchemaFromUnion(Schema unionSchema, Object value) {
        // For unions, find the schema that matches the value type
        for (Schema memberSchema : unionSchema.getTypes()) {
            if (memberSchema.getType() == Schema.Type.NULL && value == null) {
                return memberSchema;
            }
            if (memberSchema.getType() == Schema.Type.NULL) {
                continue;
            }
            // Return the first non-null schema that could match
            Schema.Type type = memberSchema.getType();
            if (matchesType(value, type, memberSchema)) {
                return memberSchema;
            }
        }
        // Fallback to first non-null type
        return unionSchema.getTypes().stream()
                .filter(s -> s.getType() != Schema.Type.NULL)
                .findFirst()
                .orElse(unionSchema.getTypes().get(0));
    }

    private static boolean matchesType(Object value, Schema.Type type, Schema schema) {
        return switch (type) {
            case STRING -> value instanceof Utf8 || value instanceof String;
            case BYTES -> value instanceof ByteBuffer;
            case INT -> value instanceof Integer;
            case LONG -> value instanceof Long;
            case FLOAT -> value instanceof Float;
            case DOUBLE -> value instanceof Double;
            case BOOLEAN -> value instanceof Boolean;
            case RECORD -> value instanceof GenericRecord;
            case ARRAY -> value instanceof List;
            case MAP -> value instanceof Map;
            case ENUM -> value instanceof org.apache.avro.generic.GenericEnumSymbol;
            case FIXED -> value instanceof org.apache.avro.generic.GenericFixed;
            default -> false;
        };
    }
}


# Kafka Avro REST API

# Purpose

A Spring Boot 3.5-based REST API that dynamically connects to a Kafka cluster and Schema Registry, consumes Avro-encoded messages, and returns them in JSON format (Avro-to-JSON conversion compatible with avro-tools tojson). Supports fine-grained consumption based on offset, timestamps, and JSONPath filtering.

🚀 Core Features
1. Kafka Partition Info

Endpoint: GET /kafka/topic/{topic}/partitions

Returns: For each partition:
- partition
- startOffset
- endOffset
- messageCount

2. Consume Message by Offset

Endpoint: GET /kafka/message

Query Params:
- topic, partition, offset

Optional: schemaSubject (defaults to {topic}-value)

Returns: One message with deserialized Avro payload as JSON.

3. Consume Range by Timestamp

Endpoint: GET /kafka/messages/timestamp-range

Query Params:
- topic, partition, start, end (timestamp range)

Optional: schemaSubject, jsonPath

Returns: List of messages in the range that optionally match a JSONPath expression.

4. Schema Registry Support

- Uses Confluent Schema Registry (env var SCHEMA_REGISTRY_URL)
- Fetches latest schema or user-specified subject
- Deserializes Avro with support for logical types like decimal

# Architecture

Controller: KafkaController handles all REST endpoints.

Service: KafkaMessageService orchestrates Kafka client logic, deserialization, and filtering.

SchemaService: Fetches schemas and deserializes Avro bytes.

KafkaClientFactory: Builds Kafka AdminClient and Consumer dynamically using broker list.

AvroToJsonConverter: Converts GenericRecord to JSON using Jackson.

JsonPathFilter: Evaluates JSONPath expressions.

🧪# Testing

Unit tests:

KafkaMessageServiceTest

KafkaControllerTest

Integration test:

KafkaIntegrationTest (tests /partitions endpoint with live server context)

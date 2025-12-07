package com.example.kafkaavrorest.service;

import io.confluent.kafka.schemaregistry.client.CachedSchemaRegistryClient;
import io.confluent.kafka.schemaregistry.client.SchemaRegistryClient;
import io.confluent.kafka.serializers.KafkaAvroDeserializer;
import org.apache.avro.generic.GenericRecord;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Service;

import java.util.HashMap;
import java.util.Map;

@Service
public class SchemaService {

    private final SchemaRegistryClient schemaRegistryClient;
    private final String registryUrl;

    public SchemaService(@Value("${schema.registry.url:#{null}}") String registryUrl) {
        this.registryUrl = registryUrl != null ? registryUrl : System.getenv("SCHEMA_REGISTRY_URL");
        if (this.registryUrl == null || this.registryUrl.isBlank()) {
            throw new IllegalStateException("SCHEMA_REGISTRY_URL must be set via environment variable or application.yml");
        }
        this.schemaRegistryClient = new CachedSchemaRegistryClient(this.registryUrl, 100);
    }

    public GenericRecord deserialize(String topic, byte[] data) {
        try (KafkaAvroDeserializer deserializer = new KafkaAvroDeserializer(schemaRegistryClient)) {
            Map<String, Object> config = new HashMap<>();
            config.put("specific.avro.reader", false);
            config.put("schema.registry.url", this.registryUrl);
            deserializer.configure(config, false);

            Object result = deserializer.deserialize(topic, data);
            if (result instanceof GenericRecord genericRecord) {
                return genericRecord;
            } else {
                throw new IllegalArgumentException("Deserialized object is not a GenericRecord: " + result);
            }
        }
    }
}

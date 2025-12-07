package com.example.kafkaavrorest.service;

import org.apache.avro.Schema;
import org.apache.avro.generic.GenericData;
import org.apache.avro.generic.GenericRecord;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.math.BigDecimal;

import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.Mockito.*;

 class KafkaMessageServiceTest {

    private KafkaMessageService service;
    private KafkaClientFactory kafkaClientFactory;
    private SchemaService schemaService;

    @BeforeEach
     void setup() {
        kafkaClientFactory = mock(KafkaClientFactory.class);
        schemaService = mock(SchemaService.class);
        service = new KafkaMessageService(kafkaClientFactory, schemaService);
    }

    @Test
     void testLogicalDecimalDeserialization() {
        // Schema with logical type: decimal
        String schemaStr = """
        {
          "type": "record",
          "name": "Transaction",
          "fields": [
            {
              "name": "amount",
              "type": {
                "type": "bytes",
                "logicalType": "decimal",
                "precision": 10,
                "scale": 2
              }
            }
          ]
        }
        """;
        Schema schema = new Schema.Parser().parse(schemaStr);

        GenericRecord entry = new GenericData.Record(schema);
        entry.put("amount", new BigDecimal("1234.56"));

        when(schemaService.deserialize(any(), any())).thenReturn(entry);

        // Check that conversion produces the expected decimal format (unscaledValue/scale)
        String json = com.example.kafkaavrorest.util.AvroToJsonConverter.convert(entry);
        // Decimal 1234.56 has unscaledValue=123456 and scale=2, so output is "123456/2"
        assertTrue(json.contains("123456/2"));
    }

    @Test
     void testJsonPathFilterMatch() {
        String json = "{\"eventType\":\"LOGIN\",\"user\":{\"id\":\"u1\"}}";
        String path = "$[?(@.eventType == 'LOGIN')]";
        assertTrue(com.example.kafkaavrorest.util.JsonPathFilter.matches(json, path));
    }

    @Test
     void testJsonPathFilterNoMatch() {
        String json = "{\"eventType\":\"LOGOUT\"}";
        String path = "$[?(@.eventType == 'LOGIN')]";
        assertFalse(com.example.kafkaavrorest.util.JsonPathFilter.matches(json, path));
    }

    @Test
     void testPartitionInfoFallbackOnException() {
        // simulate failure in AdminClient
        when(kafkaClientFactory.createAdminClient()).thenThrow(new RuntimeException("test"));
        assertThrows(RuntimeException.class, () -> service.getPartitionInfo("test-topic"));
    }
}
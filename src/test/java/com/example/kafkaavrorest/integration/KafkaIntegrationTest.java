package com.example.kafkaavrorest.integration;

import com.example.kafkaavrorest.service.KafkaClientFactory;
import com.example.kafkaavrorest.service.KafkaMessageService;
import com.example.kafkaavrorest.service.SchemaService;
import org.junit.jupiter.api.Test;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.test.mock.mockito.MockBean;
import org.springframework.boot.test.web.server.LocalServerPort;
import org.springframework.http.ResponseEntity;
import org.springframework.test.context.TestPropertySource;
import org.springframework.web.client.RestTemplate;

import java.util.List;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.when;

@SpringBootTest(webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT)
@TestPropertySource(properties = {
    "schema.registry.url=http://localhost:8081",
    "kafka.bootstrap-servers=localhost:9092"
})
public class KafkaIntegrationTest {

    @LocalServerPort
    private int port;

    @MockBean
    private KafkaMessageService kafkaMessageService;

    private final RestTemplate restTemplate = new RestTemplate();

    @Test
    public void testHealthOfPartitionEndpoint() {
        // Mock the service response
        when(kafkaMessageService.getPartitionInfo(anyString())).thenReturn(
            List.of(Map.of(
                "partition", 0,
                "startOffset", 0L,
                "endOffset", 100L,
                "messageCount", 100L
            ))
        );

        String baseUrl = "http://localhost:" + port + "/kafka/topic/test-topic/partitions";
        ResponseEntity<String> response = restTemplate.getForEntity(baseUrl, String.class);

        assertTrue(response.getStatusCode().is2xxSuccessful());
        assertNotNull(response.getBody());
        assertTrue(response.getBody().contains("partition"));
    }
}
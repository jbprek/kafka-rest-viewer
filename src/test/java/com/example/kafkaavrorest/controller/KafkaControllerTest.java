package com.example.kafkaavrorest.controller;

import com.example.kafkaavrorest.model.MessageInfo;
import com.example.kafkaavrorest.service.KafkaMessageService;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.mockito.InjectMocks;
import org.mockito.Mock;
import org.mockito.MockitoAnnotations;

import java.util.List;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.Mockito.*;

public class KafkaControllerTest {

    @Mock
    private KafkaMessageService service;

    @InjectMocks
    private KafkaController controller;

    @BeforeEach
    public void setup() {
        MockitoAnnotations.openMocks(this);
    }

    @Test
    public void testGetPartitionInfo() {
        when(service.getPartitionInfo("test-topic")).thenReturn(List.of(Map.of("partition", 0)));
        var result = controller.getPartitionInfo("test-topic");
        assertEquals(1, result.size());
        assertEquals(0, result.get(0).get("partition"));
    }

    @Test
    public void testGetMessage() {
        MessageInfo mock = new MessageInfo("topic", 0, 1L, "{}", 123456);
        when(service.getMessageAtOffset("topic", 0, 1L, null)).thenReturn(mock);
        var result = controller.getMessage("topic", 0, 1L, null);
        assertNotNull(result);
        assertEquals("topic", result.topic());
    }

    @Test
    public void testGetMessagesByTimestampRange() {
        when(service.getMessagesByTimestampRange("topic", 0, 1000L, 2000L, null, null))
                .thenReturn(List.of(new MessageInfo("topic", 0, 2L, "{}", 1500L)));
        var result = controller.getMessagesByTimestampRange("topic", 0, 1000L, 2000L, null, null);
        assertEquals(1, result.size());
    }
}
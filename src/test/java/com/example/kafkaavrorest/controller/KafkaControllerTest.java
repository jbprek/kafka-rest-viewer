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
import static org.mockito.ArgumentMatchers.*;

class KafkaControllerTest {

    @Mock
    private KafkaMessageService service;

    @InjectMocks
    private KafkaController controller;

    @BeforeEach
    void setup() {
        MockitoAnnotations.openMocks(this);
    }

    @Test
    void testGetPartitionInfo() {
        when(service.getPartitionInfo("test-topic")).thenReturn(List.of(Map.of("partition", 0)));
        var result = controller.getPartitionInfo("test-topic");
        assertEquals(1, result.size());
        assertEquals(0, result.get(0).get("partition"));
    }

    @Test
    void testGetMessage() {
        MessageInfo mock = MessageInfo.create("topic", 0, 1L, "{}", 123456L);
        when(service.getMessageAtOffset("topic", 0, 1L, null)).thenReturn(mock);
        var result = controller.getMessage("topic", 0, 1L, null);
        assertNotNull(result);
        assertEquals("topic", result.topic());
    }

    @Test
    public void testGetMessagesByTimestampRange() {
        when(service.getMessagesByTimestampRange(eq("topic"), eq(0), eq(1000L), eq(2000L), isNull(), isNull()))
                .thenReturn(List.of(MessageInfo.create("topic", 0, 2L, "{}", 1500L)));
        var result = controller.getMessagesByTimestampRange("topic", 0, "1970-01-01T00:00:01Z", "1970-01-01T00:00:02Z", null, null, null);
        assertTrue(result instanceof List);
        assertEquals(1, ((List<?>) result).size());
    }

    @Test
    public void testGetMessagesByTimestampRangeCount() {
        when(service.countMessagesByTimestampRange(eq("topic"), eq(0), eq(1000L), eq(2000L), isNull(), isNull()))
                .thenReturn(5L);
        var result = controller.getMessagesByTimestampRange("topic", 0, "1970-01-01T00:00:01Z", "1970-01-01T00:00:02Z", null, null, true);
        assertTrue(result instanceof java.util.Map);
        @SuppressWarnings("unchecked")
        Map<String, Object> countResult = (Map<String, Object>) result;
        assertEquals(5L, countResult.get("count"));
    }

    @Test
    public void testGetMessagesByTimestampRangeAllPartitions() {
        when(service.getMessagesByTimestampRange(eq("topic"), isNull(), eq(1000L), eq(2000L), isNull(), isNull()))
                .thenReturn(List.of(MessageInfo.create("topic", 0, 2L, "{}", 1500L)));
        var result = controller.getMessagesByTimestampRange("topic", null, "1970-01-01T00:00:01Z", "1970-01-01T00:00:02Z", null, null, null);
        assertTrue(result instanceof List);
        assertEquals(1, ((List<?>) result).size());
    }
}
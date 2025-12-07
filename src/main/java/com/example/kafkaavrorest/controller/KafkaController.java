package com.example.kafkaavrorest.controller;

import com.example.kafkaavrorest.model.MessageInfo;
import com.example.kafkaavrorest.service.KafkaMessageService;
import org.springframework.web.bind.annotation.*;

import java.time.Instant;
import java.util.List;
import java.util.Map;

@RestController
@RequestMapping("/kafka")
public class KafkaController {

    private final KafkaMessageService kafkaMessageService;

    public KafkaController(KafkaMessageService kafkaMessageService) {
        this.kafkaMessageService = kafkaMessageService;
    }

    @GetMapping("/topic/{topic}/partitions")
    public List<Map<String, Object>> getPartitionInfo(@PathVariable String topic) {
        return kafkaMessageService.getPartitionInfo(topic);
    }

    @GetMapping("/message")
    public MessageInfo getMessage(
            @RequestParam String topic,
            @RequestParam int partition,
            @RequestParam long offset,
            @RequestParam(required = false) String schemaSubject
    ) {
        return kafkaMessageService.getMessageAtOffset(topic, partition, offset, schemaSubject);
    }

    @GetMapping("/messages/timestamp-range")
    public List<MessageInfo> getMessagesByTimestampRange(
            @RequestParam String topic,
            @RequestParam int partition,
            @RequestParam String start,
            @RequestParam String end,
            @RequestParam(required = false) String schemaSubject,
            @RequestParam(required = false) String jsonPath
    ) {
        long startTimestamp = Instant.parse(start).toEpochMilli();
        long endTimestamp = Instant.parse(end).toEpochMilli();
        return kafkaMessageService.getMessagesByTimestampRange(topic, partition, startTimestamp, endTimestamp, schemaSubject, jsonPath);
    }
}

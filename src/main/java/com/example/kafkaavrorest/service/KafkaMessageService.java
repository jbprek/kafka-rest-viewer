package com.example.kafkaavrorest.service;

import com.example.kafkaavrorest.model.MessageInfo;
import com.example.kafkaavrorest.util.AvroToJsonConverter;
import com.example.kafkaavrorest.util.JsonPathFilter;
import org.apache.avro.generic.GenericRecord;
import org.apache.kafka.clients.admin.AdminClient;
import org.apache.kafka.clients.admin.OffsetSpec;
import org.apache.kafka.clients.admin.TopicDescription;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.ConsumerRecords;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.common.TopicPartition;
import org.springframework.stereotype.Service;

import java.time.Duration;
import java.util.*;

@Service
public class KafkaMessageService {

    private final KafkaClientFactory kafkaClientFactory;
    private final SchemaService schemaService;

    public KafkaMessageService(KafkaClientFactory kafkaClientFactory, SchemaService schemaService) {
        this.kafkaClientFactory = kafkaClientFactory;
        this.schemaService = schemaService;
    }

    public List<Map<String, Object>> getPartitionInfo(String topic) {
        try (AdminClient admin = kafkaClientFactory.createAdminClient()) {
            TopicDescription desc = admin.describeTopics(List.of(topic))
                    .allTopicNames().get().get(topic);

            List<Map<String, Object>> info = new ArrayList<>();
            for (var partitionInfo : desc.partitions()) {
                TopicPartition tp = new TopicPartition(topic, partitionInfo.partition());

                long start = admin.listOffsets(Map.of(tp, OffsetSpec.earliest()))
                        .all().get().get(tp).offset();
                long end = admin.listOffsets(Map.of(tp, OffsetSpec.latest()))
                        .all().get().get(tp).offset();

                info.add(Map.of(
                        "partition", partitionInfo.partition(),
                        "startOffset", start,
                        "endOffset", end,
                        "messageCount", end - start
                ));
            }
            return info;
        } catch (Exception e) {
            throw new RuntimeException("Failed to get partition info for topic: " + topic, e);
        }
    }

    public MessageInfo getMessageAtOffset(String topic, int partition, long offset, String schemaSubject) {
        try (KafkaConsumer<byte[], byte[]> consumer = kafkaClientFactory.createKafkaConsumer()) {
            TopicPartition tp = new TopicPartition(topic, partition);
            consumer.assign(List.of(tp));
            consumer.seek(tp, offset);

            ConsumerRecords<byte[], byte[]> records = consumer.poll(Duration.ofSeconds(5));
            for (ConsumerRecord<byte[], byte[]> consumerRecord : records) {
                if (consumerRecord.offset() == offset) {
                    GenericRecord genericRecord = schemaService.deserialize(
                            schemaSubject != null ? schemaSubject : topic + "-value",
                            consumerRecord.value()
                    );
                    String json = AvroToJsonConverter.convert(genericRecord);
                    return new MessageInfo(topic, partition, offset, json, consumerRecord.timestamp());
                }
            }
            return null;
        }
    }

    public List<MessageInfo> getMessagesByTimestampRange(String topic, int partition, long startTimestamp, long endTimestamp, String schemaSubject, String jsonPath) {
        List<MessageInfo> result = new ArrayList<>();
        try (KafkaConsumer<byte[], byte[]> consumer = kafkaClientFactory.createKafkaConsumer()) {
            TopicPartition tp = new TopicPartition(topic, partition);
            consumer.assign(List.of(tp));
            consumer.seek(tp, startOffsetForTimestamp(consumer, tp, startTimestamp));

            boolean done = false;
            while (!done) {
                ConsumerRecords<byte[], byte[]> records = consumer.poll(Duration.ofMillis(500));
                if (records.isEmpty()) {
                    done = true;
                    break;
                }
                for (ConsumerRecord<byte[], byte[]> consumerRecord : records) {
                    if (consumerRecord.timestamp() > endTimestamp) {
                        done = true;
                        break;
                    }
                    GenericRecord genericRecord = schemaService.deserialize(
                            schemaSubject != null ? schemaSubject : topic + "-value",
                            consumerRecord.value()
                    );
                    String json = AvroToJsonConverter.convert(genericRecord);
                    if (jsonPath == null || JsonPathFilter.matches(json, jsonPath)) {
                        result.add(new MessageInfo(
                                consumerRecord.topic(),
                                consumerRecord.partition(),
                                consumerRecord.offset(),
                                json,
                                consumerRecord.timestamp()
                        ));
                    }
                }
            }
        }
        return result;
    }

    private long startOffsetForTimestamp(KafkaConsumer<byte[], byte[]> consumer, TopicPartition tp, long timestamp) {
        var offsets = consumer.offsetsForTimes(Map.of(tp, timestamp));
        var offsetAndTimestamp = offsets.get(tp);
        return offsetAndTimestamp != null ? offsetAndTimestamp.offset() : consumer.beginningOffsets(List.of(tp)).get(tp);
    }
}

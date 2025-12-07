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
import java.time.Instant;
import java.time.ZoneOffset;
import java.time.format.DateTimeFormatter;
import java.util.*;

@Service
public class KafkaMessageService {

    private static final DateTimeFormatter ISO_FORMATTER =
        DateTimeFormatter.ISO_INSTANT.withZone(ZoneOffset.UTC);

    private final KafkaClientFactory kafkaClientFactory;
    private final SchemaService schemaService;

    public KafkaMessageService(KafkaClientFactory kafkaClientFactory, SchemaService schemaService) {
        this.kafkaClientFactory = kafkaClientFactory;
        this.schemaService = schemaService;
    }

    public List<Map<String, Object>> getPartitionInfo(String topic) {
        try (AdminClient admin = kafkaClientFactory.createAdminClient();
             KafkaConsumer<byte[], byte[]> consumer = kafkaClientFactory.createKafkaConsumer()) {

            TopicDescription desc = admin.describeTopics(List.of(topic))
                    .allTopicNames().get().get(topic);

            List<Map<String, Object>> info = new ArrayList<>();
            for (var partitionInfo : desc.partitions()) {
                TopicPartition tp = new TopicPartition(topic, partitionInfo.partition());

                long start = admin.listOffsets(Map.of(tp, OffsetSpec.earliest()))
                        .all().get().get(tp).offset();
                long end = admin.listOffsets(Map.of(tp, OffsetSpec.latest()))
                        .all().get().get(tp).offset();

                Map<String, Object> partitionData = new LinkedHashMap<>();
                partitionData.put("partition", partitionInfo.partition());
                partitionData.put("startOffset", start);
                partitionData.put("endOffset", end);
                partitionData.put("messageCount", end - start);

                // Get timestamps of first and last messages if partition is not empty
                if (end > start) {
                    consumer.assign(List.of(tp));

                    // Get first message timestamp
                    consumer.seek(tp, start);
                    ConsumerRecords<byte[], byte[]> firstRecords = consumer.poll(Duration.ofSeconds(2));
                    if (!firstRecords.isEmpty()) {
                        long firstTimestamp = firstRecords.iterator().next().timestamp();
                        partitionData.put("firstMessageTimestamp", ISO_FORMATTER.format(Instant.ofEpochMilli(firstTimestamp)));
                    }

                    // Get last message timestamp (end - 1 is the last message offset)
                    consumer.seek(tp, end - 1);
                    ConsumerRecords<byte[], byte[]> lastRecords = consumer.poll(Duration.ofSeconds(2));
                    if (!lastRecords.isEmpty()) {
                        long lastTimestamp = lastRecords.iterator().next().timestamp();
                        partitionData.put("lastMessageTimestamp", ISO_FORMATTER.format(Instant.ofEpochMilli(lastTimestamp)));
                    }
                }

                info.add(partitionData);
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
                    return MessageInfo.create(topic, partition, offset, json, consumerRecord.timestamp());
                }
            }
            return null;
        }
    }

    public List<MessageInfo> getMessagesByTimestampRange(String topic, Integer partition, long startTimestamp, long endTimestamp, String schemaSubject, String jsonPath) {
        List<MessageInfo> result = new ArrayList<>();

        // Get list of partitions to query
        List<Integer> partitions = getPartitionsToQuery(topic, partition);

        try (KafkaConsumer<byte[], byte[]> consumer = kafkaClientFactory.createKafkaConsumer()) {
            for (Integer partitionId : partitions) {
                TopicPartition tp = new TopicPartition(topic, partitionId);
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
                            result.add(MessageInfo.create(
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
        }

        // Sort by timestamp when querying multiple partitions
        if (partitions.size() > 1) {
            result.sort((a, b) -> a.timestamp().compareTo(b.timestamp()));
        }

        return result;
    }

    public long countMessagesByTimestampRange(String topic, Integer partition, long startTimestamp, long endTimestamp, String schemaSubject, String jsonPath) {
        long count = 0;

        // Get list of partitions to query
        List<Integer> partitions = getPartitionsToQuery(topic, partition);

        try (KafkaConsumer<byte[], byte[]> consumer = kafkaClientFactory.createKafkaConsumer()) {
            for (Integer partitionId : partitions) {
                TopicPartition tp = new TopicPartition(topic, partitionId);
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
                        if (jsonPath == null) {
                            count++;
                        } else {
                            GenericRecord genericRecord = schemaService.deserialize(
                                    schemaSubject != null ? schemaSubject : topic + "-value",
                                    consumerRecord.value()
                            );
                            String json = AvroToJsonConverter.convert(genericRecord);
                            if (JsonPathFilter.matches(json, jsonPath)) {
                                count++;
                            }
                        }
                    }
                }
            }
        }
        return count;
    }

    private List<Integer> getPartitionsToQuery(String topic, Integer partition) {
        if (partition != null) {
            return List.of(partition);
        }
        // Get all partitions for the topic
        try (AdminClient admin = kafkaClientFactory.createAdminClient()) {
            TopicDescription desc = admin.describeTopics(List.of(topic))
                    .allTopicNames().get().get(topic);
            return desc.partitions().stream()
                    .map(p -> p.partition())
                    .toList();
        } catch (Exception e) {
            throw new RuntimeException("Failed to get partitions for topic: " + topic, e);
        }
    }

    private long startOffsetForTimestamp(KafkaConsumer<byte[], byte[]> consumer, TopicPartition tp, long timestamp) {
        var offsets = consumer.offsetsForTimes(Map.of(tp, timestamp));
        var offsetAndTimestamp = offsets.get(tp);
        return offsetAndTimestamp != null ? offsetAndTimestamp.offset() : consumer.beginningOffsets(List.of(tp)).get(tp);
    }
}

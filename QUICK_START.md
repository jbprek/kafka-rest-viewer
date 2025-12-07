# Quick Start Guide

## Prerequisites
- Java 21
- Maven 3.6+
- Access to a Kafka cluster
- Access to a Confluent Schema Registry

## Environment Setup

### Windows (CMD)
```cmd
set SCHEMA_REGISTRY_URL=http://localhost:8081
```

### Windows (PowerShell)
```powershell
$env:SCHEMA_REGISTRY_URL="http://localhost:8081"
```

### Linux/Mac
```bash
export SCHEMA_REGISTRY_URL=http://localhost:8081
```

## Build & Run

### Build the project
```bash
mvn clean package
```

### Run the application
```bash
mvn spring-boot:run
```

Or run the JAR directly:
```bash
java -jar target/kafka-avro-rest-0.0.1-SNAPSHOT.jar
```

## API Endpoints

### 1. Get Partition Information
Returns metadata for all partitions of a topic.

```bash
curl http://localhost:8080/kafka/topic/{topic}/partitions
```

**Example:**
```bash
curl http://localhost:8080/kafka/topic/user-events/partitions
```

**Response:**
```json
[
  {
    "partition": 0,
    "startOffset": 0,
    "endOffset": 1523,
    "messageCount": 1523
  },
  {
    "partition": 1,
    "startOffset": 0,
    "endOffset": 1487,
    "messageCount": 1487
  }
]
```

### 2. Get Message by Offset
Retrieves a single message at a specific offset.

```bash
curl "http://localhost:8080/kafka/message?topic={topic}&partition={partition}&offset={offset}&schemaSubject={optional}"
```

**Example:**
```bash
curl "http://localhost:8080/kafka/message?topic=user-events&partition=0&offset=100"
```

**With custom schema subject:**
```bash
curl "http://localhost:8080/kafka/message?topic=user-events&partition=0&offset=100&schemaSubject=UserEvent-value"
```

**Response:**
```json
{
  "topic": "user-events",
  "partition": 0,
  "offset": 100,
  "timestamp": 1638316800000,
  "payload": "{\"userId\":\"user123\",\"eventType\":\"LOGIN\",\"timestamp\":1638316800000}"
}
```

### 3. Get Messages by Timestamp Range
Retrieves all messages within a timestamp range, with optional JSONPath filtering.

```bash
curl "http://localhost:8080/kafka/messages/timestamp-range?topic={topic}&partition={partition}&start={startTimestamp}&end={endTimestamp}&schemaSubject={optional}&jsonPath={optional}"
```

**Example - All messages in range:**
```bash
curl "http://localhost:8080/kafka/messages/timestamp-range?topic=user-events&partition=0&start=1638316800000&end=1638320400000"
```

**Example - Filter by JSONPath:**
```bash
curl "http://localhost:8080/kafka/messages/timestamp-range?topic=user-events&partition=0&start=1638316800000&end=1638320400000&jsonPath=$[?(@.eventType=='LOGIN')]"
```

**Response:**
```json
[
  {
    "topic": "user-events",
    "partition": 0,
    "offset": 100,
    "timestamp": 1638316850000,
    "payload": "{\"userId\":\"user123\",\"eventType\":\"LOGIN\"}"
  },
  {
    "topic": "user-events",
    "partition": 0,
    "offset": 105,
    "timestamp": 1638317000000,
    "payload": "{\"userId\":\"user456\",\"eventType\":\"LOGIN\"}"
  }
]
```

## JSONPath Examples

### Filter by field value
```
$[?(@.eventType == 'LOGIN')]
```

### Filter by numeric comparison
```
$[?(@.amount > 100)]
```

### Filter by nested field
```
$[?(@.user.role == 'ADMIN')]
```

### Multiple conditions
```
$[?(@.eventType == 'PURCHASE' && @.amount > 1000)]
```

### Check field exists
```
$[?(@.errorCode)]
```

## Configuration

### application.yml
```yaml
kafka:
  bootstrap-servers:
    - localhost:9092
    # - broker2:9092  # Add more brokers as needed

schema:
  registry:
    url: ${SCHEMA_REGISTRY_URL:http://localhost:8081}

spring:
  main:
    allow-bean-definition-overriding: true
```

### Update Kafka Brokers
Edit `src/main/resources/application.yml` and modify the `bootstrap-servers` list:
```yaml
kafka:
  bootstrap-servers:
    - kafka-broker-1.example.com:9092
    - kafka-broker-2.example.com:9092
    - kafka-broker-3.example.com:9092
```

## Testing

### Run all tests
```bash
mvn test
```

### Run specific test class
```bash
mvn test -Dtest=KafkaMessageServiceTest
```

### Skip tests during build
```bash
mvn clean package -DskipTests
```

## Troubleshooting

### Issue: "SCHEMA_REGISTRY_URL environment variable is not set"
**Solution:** Set the environment variable before starting the application.

### Issue: Cannot connect to Kafka
**Solution:** 
1. Check bootstrap servers in `application.yml`
2. Verify Kafka is running: `telnet localhost 9092`
3. Check network connectivity and firewall rules

### Issue: Schema not found
**Solution:**
1. Verify Schema Registry is running
2. Check the schema subject name (default is `{topic}-value`)
3. Use the `schemaSubject` parameter to specify custom subject

### Issue: JSONPath filter returns no results
**Solution:**
1. Test JSONPath expression online: https://jsonpath.com/
2. Verify the JSON structure matches your filter
3. Check for correct syntax: `$[?(@.field == 'value')]`

## Performance Tips

1. **Partition Selection**: Query specific partitions rather than all partitions
2. **Timestamp Ranges**: Use narrow time windows for better performance
3. **JSONPath Filters**: Apply filters to reduce data transfer
4. **Schema Caching**: SchemaService caches up to 100 schemas
5. **Consumer Groups**: Each request creates a unique consumer group ID to avoid conflicts

## Project Structure
```
kafka-rest-viewer/
├── src/
│   ├── main/
│   │   ├── java/com/example/kafkaavrorest/
│   │   │   ├── KafkaAvroRestApplication.java
│   │   │   ├── controller/
│   │   │   │   └── KafkaController.java
│   │   │   ├── model/
│   │   │   │   └── MessageInfo.java
│   │   │   ├── service/
│   │   │   │   ├── KafkaClientFactory.java
│   │   │   │   ├── KafkaMessageService.java
│   │   │   │   └── SchemaService.java
│   │   │   └── util/
│   │   │       ├── AvroToJsonConverter.java
│   │   │       └── JsonPathFilter.java
│   │   └── resources/
│   │       └── application.yml
│   └── test/
│       └── java/com/example/kafkaavrorest/
│           ├── controller/
│           │   └── KafkaControllerTest.java
│           ├── integration/
│           │   └── KafkaIntegrationTest.java
│           └── service/
│               └── KafkaMessageServiceTest.java
├── pom.xml
├── README.md
└── IMPLEMENTATION_SUMMARY.md
```

## Support

For issues or questions:
1. Check the IMPLEMENTATION_SUMMARY.md for detailed implementation notes
2. Review the test files for usage examples
3. Check Kafka and Schema Registry logs for connectivity issues


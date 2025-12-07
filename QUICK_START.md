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
Returns metadata for all partitions of a topic including first and last message timestamps.

```bash
curl http://localhost:8080/kafka/topic/{topic}/partitions
```

**Example:**
```bash
curl http://localhost:8080/kafka/topic/birth.register.avro/partitions
```

**Response:**
```json
[
  {
    "partition": 0,
    "startOffset": 0,
    "endOffset": 5487,
    "messageCount": 5487,
    "firstMessageTimestamp": "2025-11-01T10:30:00.000Z",
    "lastMessageTimestamp": "2025-12-07T17:45:30.123Z"
  },
  {
    "partition": 1,
    "startOffset": 0,
    "endOffset": 4892,
    "messageCount": 4892,
    "firstMessageTimestamp": "2025-11-01T10:30:05.000Z",
    "lastMessageTimestamp": "2025-12-07T17:44:55.456Z"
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
curl "http://localhost:8080/kafka/message?topic=birth.register.avro&partition=0&offset=5487"
```

**With custom schema subject:**
```bash
curl "http://localhost:8080/kafka/message?topic=birth.register.avro&partition=0&offset=5487&schemaSubject=birth.register.avro-value"
```

**Response:**
```json
{
  "topic": "birth.register.avro",
  "partition": 0,
  "offset": 5487,
  "timestamp": "2025-12-07T14:06:27.560Z",
  "payload": "{\"id\":{\"long\":5487},\"name\":{\"string\":\"yHTYS\"},\"sex\":{\"string\":\"M\"},\"dob\":{\"int.date\":\"2025-11-28T00:00:00Z\"},\"town\":{\"string\":\"Dublin\"},\"registrationTime\":{\"long.timestamp-millis\":\"2025-12-07T14:06:27.560Z\"},\"weight\":{\"bytes.decimal\":5.84}}"
}
```

**Formatted payload:**
```json
{
  "id": {"long": 5487},
  "name": {"string": "yHTYS"},
  "sex": {"string": "M"},
  "dob": {"int.date": "2025-11-28T00:00:00Z"},
  "town": {"string": "Dublin"},
  "registrationTime": {"long.timestamp-millis": "2025-12-07T14:06:27.560Z"},
  "weight": {"bytes.decimal": 5.84}
}
```

### 3. Get Messages by Timestamp Range
Retrieves all messages within a timestamp range, with optional JSONPath filtering.

```bash
curl "http://localhost:8080/kafka/messages/timestamp-range?topic={topic}&partition={partition}&start={startTimestamp}&end={endTimestamp}&schemaSubject={optional}&jsonPath={optional}&count={optional}"
```

**Parameters:**
| Parameter      | Required | Description |
|----------------|----------|-------------|
| `topic`        | Yes      | Kafka topic name |
| `partition`    | No       | Partition number (if omitted, searches all partitions) |
| `start`        | Yes      | Start timestamp (ISO 8601 format, e.g., `2025-12-01T00:00:00Z`) |
| `end`          | Yes      | End timestamp (ISO 8601 format, e.g., `2025-12-07T23:59:59Z`) |
| `schemaSubject`| No       | Schema subject name (defaults to `{topic}-value`) |
| `jsonPath`     | No       | JSONPath filter expression |
| `count`        | No       | If `true`, returns only the count of matching messages |

**Example - All messages in range (specific partition):**
```bash
curl "http://localhost:8080/kafka/messages/timestamp-range?topic=birth.register.avro&partition=0&start=2025-12-01T00:00:00Z&end=2025-12-07T23:59:59Z"
```

**Example - All messages in range (all partitions):**
```bash
curl "http://localhost:8080/kafka/messages/timestamp-range?topic=birth.register.avro&start=2025-12-01T00:00:00Z&end=2025-12-07T23:59:59Z"
```

**Example - Filter by town (Cork births only):**
```bash
curl "http://localhost:8080/kafka/messages/timestamp-range?topic=birth.register.avro&partition=0&start=2025-12-01T00:00:00Z&end=2025-12-07T23:59:59Z&jsonPath=%24%5B%3F%28%40.town.string%3D%3D%27Cork%27%29%5D"
```
> JSONPath: `$[?(@.town.string=='Dublin')]` (URL-encoded)

**Example - Filter by sex (Male births only):**
```bash
curl "http://localhost:8080/kafka/messages/timestamp-range?topic=birth.register.avro&partition=0&start=2025-12-01T00:00:00Z&end=2025-12-07T23:59:59Z&jsonPath=%24%5B%3F%28%40.sex.string%3D%3D%27M%27%29%5D"
```
> JSONPath: `$[?(@.sex.string=='M')]` (URL-encoded)

**Example - Using curl with --data-urlencode (easier):**
```bash
curl -G "http://localhost:8080/kafka/messages/timestamp-range" \
  --data-urlencode "topic=birth.register.avro" \
  --data-urlencode "partition=0" \
  --data-urlencode "start=2025-12-01T00:00:00Z" \
  --data-urlencode "end=2025-12-07T23:59:59Z" \
  --data-urlencode "jsonPath=\$[?(@.town.string=='Dublin')]"
```

**Example - Using Postman:**

1. Create a new **GET** request
2. Set the URL to: `http://localhost:8080/kafka/messages/timestamp-range`
3. Go to the **Params** tab and add the following key-value pairs:

| Key           | Value                          |
|---------------|--------------------------------|
| `topic`       | `birth.register.avro`          |
| `partition`   | `0`                            |
| `start`       | `2025-12-01T00:00:00Z`         |
| `end`         | `2025-12-07T23:59:59Z`         |
| `jsonPath`    | `$[?(@.town.string=='Dublin')]`|

> **Note:** Postman automatically URL-encodes the parameter values, so you can enter the JSONPath expression directly without manual encoding.

![Postman Params Tab](https://learning.postman.com/docs/sending-requests/requests/#sending-parameters)

**Example - Count messages only (without fetching data):**
```bash
curl "http://localhost:8080/kafka/messages/timestamp-range?topic=birth.register.avro&partition=0&start=2025-12-01T00:00:00Z&end=2025-12-07T23:59:59Z&count=true"
```

**Count response (specific partition):**
```json
{
  "topic": "birth.register.avro",
  "partition": 0,
  "start": "2025-12-01T00:00:00Z",
  "end": "2025-12-07T23:59:59Z",
  "count": 1523
}
```

**Example - Count all partitions:**
```bash
curl "http://localhost:8080/kafka/messages/timestamp-range?topic=birth.register.avro&start=2025-12-01T00:00:00Z&end=2025-12-07T23:59:59Z&count=true"
```

**Count response (all partitions):**
```json
{
  "topic": "birth.register.avro",
  "partition": "all",
  "start": "2025-12-01T00:00:00Z",
  "end": "2025-12-07T23:59:59Z",
  "count": 10379
}
```

**Example - Count with JSONPath filter (count Dublin births only):**
```bash
curl -G "http://localhost:8080/kafka/messages/timestamp-range" \
  --data-urlencode "topic=birth.register.avro" \
  --data-urlencode "partition=0" \
  --data-urlencode "start=2025-12-01T00:00:00Z" \
  --data-urlencode "end=2025-12-07T23:59:59Z" \
  --data-urlencode "jsonPath=\$[?(@.town.string=='Dublin')]" \
  --data-urlencode "count=true"
```

**Count with filter response:**
```json
{
  "topic": "birth.register.avro",
  "partition": 0,
  "start": "2025-12-01T00:00:00Z",
  "end": "2025-12-07T23:59:59Z",
  "jsonPath": "$[?(@.town.string=='Dublin')]",
  "count": 342
}
```

**Response:**
```json
[
  {
    "topic": "birth.register.avro",
    "partition": 0,
    "offset": 5485,
    "timestamp": "2025-12-07T14:05:30.123Z",
    "payload": "{\"id\":{\"long\":5485},\"name\":{\"string\":\"John\"},\"sex\":{\"string\":\"M\"},\"dob\":{\"int.date\":\"2025-11-26T00:00:00Z\"},\"town\":{\"string\":\"Dublin\"},\"registrationTime\":{\"long.timestamp-millis\":\"2025-12-07T14:05:30.123Z\"},\"weight\":{\"bytes.decimal\":3.20}}"
  },
  {
    "topic": "birth.register.avro",
    "partition": 0,
    "offset": 5487,
    "timestamp": "2025-12-07T14:06:27.560Z",
    "payload": "{\"id\":{\"long\":5487},\"name\":{\"string\":\"yHTYS\"},\"sex\":{\"string\":\"M\"},\"dob\":{\"int.date\":\"2025-11-28T00:00:00Z\"},\"town\":{\"string\":\"Dublin\"},\"registrationTime\":{\"long.timestamp-millis\":\"2025-12-07T14:06:27.560Z\"},\"weight\":{\"bytes.decimal\":5.84}}"
  }
]
```

**Formatted payload example:**
```json
{
  "id": {"long": 5487},
  "name": {"string": "yHTYS"},
  "sex": {"string": "M"},
  "dob": {"int.date": "2025-11-28T00:00:00Z"},
  "town": {"string": "Dublin"},
  "registrationTime": {"long.timestamp-millis": "2025-12-07T14:06:27.560Z"},
  "weight": {"bytes.decimal": 5.84}
}
```

> **Note on Type Specifiers:**
> - `{"long": value}` - Long integer
> - `{"string": value}` - String value
> - `{"int.date": value}` - Date logical type (ISO timestamp at midnight UTC)
> - `{"long.timestamp-millis": value}` - Timestamp in milliseconds (ISO format)
> - `{"bytes.decimal": value}` - Decimal number

## JSONPath Examples

> **Important:** When using JSONPath in URLs, special characters must be URL-encoded.
> Use `curl -G --data-urlencode` for easier encoding, or encode manually.

### URL Encoding Reference
| Character | Encoded |
|-----------|---------|
| `$`       | `%24`   |
| `[`       | `%5B`   |
| `]`       | `%5D`   |
| `@`       | `%40`   |
| `(`       | `%28`   |
| `)`       | `%29`   |
| `=`       | `%3D`   |
| `'`       | `%27`   |
| ` ` (space) | `%20` |

### Filter by field value (births in Dublin)
```
$[?(@.town.string == 'Dublin')]
```

### Filter by sex
```
$[?(@.sex.string == 'M')]
$[?(@.sex.string == 'F')]
```

### Filter by numeric comparison (id greater than 5000)
```
$[?(@.id.long > 5000)]
```

### Multiple conditions (Male births in Dublin)
```
$[?(@.sex.string == 'M' && @.town.string == 'Dublin')]
```

### Check field exists
```
$[?(@.weight)]
```

### Filter by name pattern (names starting with 'J')
Note: JSONPath has limited regex support, exact match works best:
```
$[?(@.name.string == 'John')]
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


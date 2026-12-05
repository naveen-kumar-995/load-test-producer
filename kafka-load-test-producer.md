# Kafka Load Test Producer

## 1. Overview

Java 21 Kafka load-test application using virtual threads, a shared TPS
limiter, and custom Java object serializers.

The application exposes:

-   `POST /producer/start`
-   `POST /producer/stop`
-   `GET /producer/status`
-   `GET /ping`

## 2. Configuration

Environment variables:

  Variable                      Description              Default
  ----------------------------- ------------------------ ----------------------
  `ADMIN_PORT`                  HTTP admin port          `8085`
  `KAFKA_BOOTSTRAP_SERVERS`     Kafka brokers            `localhost:9092`
  `KAFKA_TOPIC`                 Default topic            `load-test`
  `KAFKA_CLIENT_ID`             Producer client ID       `load-test-producer`
  `KAFKA_ACKS`                  Kafka acknowledgements   `1`
  `KAFKA_ENABLE_IDEMPOTENCE`    Enable idempotence       `false`
  `KAFKA_COMPRESSION`           Compression              `lz4`
  `KAFKA_RETRIES`               Producer retries         `Integer.MAX_VALUE`
  `KAFKA_LINGER_MS`             Linger time              `5`
  `KAFKA_BATCH_SIZE`            Batch size               `65536`
  `KAFKA_BUFFER_MEMORY`         Producer buffer memory   `134217728`
  `KAFKA_DELIVERY_TIMEOUT_MS`   Delivery timeout         `120000`
  `KAFKA_REQUEST_TIMEOUT_MS`    Request timeout          `30000`
  `KAFKA_MAX_IN_FLIGHT`         Max in-flight requests   `5`
  `KAFKA_MAX_REQUEST_SIZE`      Max request size         `1048576`
  `PRODUCER_THREADS`            Virtual-thread workers   `32`
  `TPS`                         Default TPS              `10000`
  `TOTAL_MESSAGES`              Default total volume     `Long.MAX_VALUE`

## 3. IntelliJ Startup

Open:

`Run -> Edit Configurations -> StartApplication`

Configure:

``` text
ADMIN_PORT=8085
KAFKA_BOOTSTRAP_SERVERS=localhost:9092
KAFKA_TOPIC=carrier-handover
KAFKA_CLIENT_ID=load-test-producer
KAFKA_ACKS=all
KAFKA_ENABLE_IDEMPOTENCE=true
KAFKA_COMPRESSION=lz4
KAFKA_LINGER_MS=5
KAFKA_BATCH_SIZE=65536
KAFKA_BUFFER_MEMORY=134217728
PRODUCER_THREADS=64
TPS=50000
TOTAL_MESSAGES=1000000
```

Run `StartApplication`.

Expected:

``` text
Starting Kafka Load Test Producer...
Kafka Load Test Producer started on port 8085
```

## 4. Windows PowerShell

``` powershell
$env:ADMIN_PORT="8085"
$env:KAFKA_BOOTSTRAP_SERVERS="localhost:9092"
$env:KAFKA_TOPIC="carrier-handover"
$env:KAFKA_CLIENT_ID="load-test-producer"
$env:KAFKA_ACKS="all"
$env:KAFKA_ENABLE_IDEMPOTENCE="true"
$env:KAFKA_COMPRESSION="lz4"
$env:PRODUCER_THREADS="64"
$env:TPS="50000"
$env:TOTAL_MESSAGES="1000000"

java -jar target/load-test-producer-1.0.0.jar
```

## 5. Linux / Docker Environment File

Create:

``` text
/home/apps/load-test/config/load-test.env
```

Example:

``` properties
ADMIN_PORT=8085
KAFKA_BOOTSTRAP_SERVERS=172.25.4.100:9092
KAFKA_TOPIC=carrier-handover
KAFKA_CLIENT_ID=load-test-producer
KAFKA_ACKS=all
KAFKA_ENABLE_IDEMPOTENCE=true
KAFKA_COMPRESSION=lz4
KAFKA_LINGER_MS=5
KAFKA_BATCH_SIZE=65536
KAFKA_BUFFER_MEMORY=134217728
KAFKA_DELIVERY_TIMEOUT_MS=120000
KAFKA_REQUEST_TIMEOUT_MS=30000
KAFKA_MAX_IN_FLIGHT=5
KAFKA_MAX_REQUEST_SIZE=1048576
PRODUCER_THREADS=64
TPS=50000
TOTAL_MESSAGES=1000000
```

Linux shell:

``` bash
export $(grep -v '^#' /home/apps/load-test/config/load-test.env | xargs)
java -jar load-test-producer-1.0.0.jar
```

Docker Compose:

``` yaml
services:
  kafka-load-test:
    image: kafka-load-test:1.0
    container_name: kafka-load-test
    env_file:
      - ./config/load-test.env
    ports:
      - "8085:8085"
```

## 6. API Endpoints

  Method   Endpoint             Description
  -------- -------------------- -------------------------------
  `GET`    `/ping`              Server health check
  `POST`   `/producer/start`    Start a load test
  `POST`   `/producer/stop`     Stop the current load test
  `GET`    `/producer/status`   Current status and statistics

## 7. Start Producer

Request:

``` http
POST /producer/start
Content-Type: application/json
```

Example:

``` bash
curl -X POST http://localhost:8085/producer/start   -H "Content-Type: application/json"   -d '{
    "topic": "carrier-handover",
    "totalMessages": 1000000,
    "maxTps": 50000,
    "threads": 64,
    "payload": "LOAD_TEST_MESSAGE"
  }'
```

Payload:

``` json
{
  "topic": "carrier-handover",
  "totalMessages": 1000000,
  "maxTps": 50000,
  "threads": 64,
  "payload": "LOAD_TEST_MESSAGE"
}
```

Fields:

  Field             Type     Description
  ----------------- -------- ------------------------------------
  `topic`           String   Kafka topic
  `totalMessages`   long     Total number of messages
  `maxTps`          int      Global TPS limit
  `threads`         int      Number of virtual-thread workers
  `payload`         String   Payload used by `MessageGenerator`

`maxTps` is global across all workers. For example, 64 workers with
`maxTps=50000` means approximately 50,000 TPS total, not 64 × 50,000.

## 8. Generated Message

`MessageGenerator` creates a `MessageRequest` from the configured
payload and assigns a generated message ID to each `MessagePart` using:

``` text
MiddlewareConstant.MW_MESSAGE_ID
```

The generated object is published as:

``` java
new ProducerRecord<>(
    topic,
    null,
    messageRequest
);
```

The Kafka key is currently `null`.

## 9. Serialization

The producer uses:

``` text
com.itextos.beacon.commonlib.message.serialize.KeySerializer
com.itextos.beacon.commonlib.message.serialize.ValueSerializer
```

The serializers use Java `ObjectOutputStream`, so the consumer must use
a compatible deserialization mechanism.

## 10. Status

``` bash
curl http://localhost:8085/producer/status
```

Example:

``` json
{
  "status": "RUNNING",
  "topic": "carrier-handover",
  "configuredTps": 50000,
  "workerCount": 64,
  "activeWorkers": 64,
  "totalMessages": 1000000,
  "reserved": 450000,
  "sent": 449950,
  "success": 449900,
  "failure": 50,
  "serializationFailure": 0,
  "inFlight": 50,
  "bytesSent": 123456789,
  "elapsedMillis": 9021,
  "sentTps": 49834.12,
  "successTps": 49828.58
}
```

## 11. Stop

``` bash
curl -X POST http://localhost:8085/producer/stop
```

Example:

``` json
{
  "status": "SUCCESS",
  "message": "Producer stop initiated"
}
```

Stopping the producer session does not stop the HTTP admin server.

## 12. Complete Test Flow

Start:

``` bash
java -jar load-test-producer-1.0.0.jar
```

Health check:

``` bash
curl http://localhost:8085/ping
```

Expected:

``` text
pong
```

Start test:

``` bash
curl -X POST http://localhost:8085/producer/start   -H "Content-Type: application/json"   -d '{
    "topic": "carrier-handover",
    "totalMessages": 1000000,
    "maxTps": 50000,
    "threads": 64,
    "objectType": "SubmissionObject",
    "payload": "LOAD_TEST_MESSAGE"
  }'
```

Monitor:

``` bash
curl http://localhost:8085/producer/status
```

Stop:

``` bash
curl -X POST http://localhost:8085/producer/stop
```

Check final status:

``` bash
curl http://localhost:8085/producer/status
```

## 13. Example Test Configurations

### 10K TPS

``` json
{
  "topic": "carrier-handover",
  "totalMessages": 1000000,
  "maxTps": 10000,
  "threads": 32,
  "payload": "LOAD_TEST_MESSAGE"
}
```

### 50K TPS

``` json
{
  "topic": "carrier-handover",
  "totalMessages": 5000000,
  "maxTps": 50000,
  "threads": 64,
  "payload": "LOAD_TEST_MESSAGE"
}
```

### 100K TPS

``` json
{
  "topic": "carrier-handover",
  "totalMessages": 10000000,
  "maxTps": 100000,
  "threads": 128,
  "payload": "LOAD_TEST_MESSAGE"
}
```

Before high-TPS tests, verify Kafka broker capacity, topic partition
count, replication, network bandwidth, message size, and consumer
capacity.

## 14. Application Shutdown

`POST /producer/stop` stops only the current producer session.

The application itself remains alive until the JVM receives an external
shutdown signal.

For Docker:

``` bash
docker stop kafka-load-test
```

For Linux:

``` bash
kill <pid>
```

The JVM shutdown hook stops the admin server and closes the producer
before the JVM exits.

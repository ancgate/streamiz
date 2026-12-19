# 15 - Queue to sink

A pipeline that takes raw messages off a queue, parses them with [ChoETL](https://github.com/Cinchoo/ChoETL), validates each record, and routes it: valid records go to a sink topic as JSON, invalid ones to an error topic with the reason. No message is dropped and a bad message never stops the application.

```
orders-raw ──> parse (ChoETL) ──> validate ──┬── valid ───> orders-valid   (order as JSON)
                                             └── invalid ─> orders-errors  ({"reason", "raw"})
```

```bash
cd examples/15-QueueToSink/src
dotnet run -- validate-and-route
```

## Streamiz reads only from Kafka

Streamiz is a Kafka Streams library: its sources and sinks are Kafka topics. To use this pipeline with another queue (RabbitMQ, Azure Service Bus, Amazon SQS, IBM MQ, a file drop...), get the messages into Kafka first, then point the pipeline at that topic:

- **Kafka Connect source connector**: the usual way. There are connectors for RabbitMQ, JMS / IBM MQ, SQS, Azure Service Bus, files, databases (CDC with Debezium) and more. No code to write.
- **A small bridge**: a worker that consumes the queue with its own client and produces each message to `orders-raw` with `Confluent.Kafka`. Use it when no connector fits.

The same applies to the sink side: `orders-valid` and `orders-errors` are Kafka topics, and a Kafka Connect sink connector (JDBC, Elasticsearch, S3, a queue...) moves them to their final destination.

## validate-and-route

Each message on `orders-raw` is one CSV line with no header: `orderId,customerId,product,quantity,unitPrice`.

1. **Parse**: `ChoCSVReader<Order>` maps the columns by position (`[ChoCSVRecordField(n)]`) into an `Order`, with the invariant culture so `49.90` reads the same on every machine. A value that doesn't convert (`two` as a quantity), a line without exactly five columns (`ColumnCountStrict`), or a message holding more than one line makes the parse fail; the exception is caught and becomes the rejection reason.
2. **Validate**: order id, customer id and product are required; quantity and unit price must be positive.
3. **Route**: `Branch` splits the stream. Valid orders are serialized to camelCase JSON and written to `orders-valid`; the others are written to `orders-errors` as `{"reason": ..., "raw": ...}`, keeping the original message so it can be fixed and replayed. The record key is kept on both sides.

Parse and validation failures are values in the stream, not exceptions, so no exception handler is needed. Use a [dead letter queue](../07-ErrorHandling/README.md) for failures you don't expect.

```
o1 -> o1,c1,keyboard,2,49.90     => orders-valid:  {"orderId":"o1","customerId":"c1","product":"keyboard","quantity":2,"unitPrice":49.90}
o2 -> o2,,mouse,1,19.99          => orders-errors: {"reason":"missing customer id","raw":"o2,,mouse,1,19.99"}
o3 -> o3,c3,screen,two,199.00    => orders-errors: {"reason":"unparseable: The input string 'two' was not in a correct format.", ...}
o4 -> o4,c4,cable,-3,5.00        => orders-errors: {"reason":"quantity must be positive, was -3", ...}
o5 -> o5,c5,headset,1,89.50      => orders-valid:  {"orderId":"o5",...}
```

Try it against the local cluster (`environment/docker-compose.yml`):

```bash
kafka-topics --bootstrap-server localhost:9092 --create --topic orders-raw
kafka-console-producer --bootstrap-server localhost:9092 --topic orders-raw \
  --property parse.key=true --property key.separator=:
o1:o1,c1,keyboard,2,49.90
o2:o2,,mouse,1,19.99
```

```bash
kafka-console-consumer --bootstrap-server localhost:9092 --topic orders-valid --from-beginning
kafka-console-consumer --bootstrap-server localhost:9092 --topic orders-errors --from-beginning
```

## Tests

`tests/ValidateAndRouteTests.cs` runs the topology with the `TopologyTestDriver`, so no Kafka is needed: the five messages above (two reach the sink, three the error topic), an empty message, malformed messages (wrong column count, two orders in one message), and each validation rule.

```bash
dotnet test examples/15-QueueToSink/tests
```

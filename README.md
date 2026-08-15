# kafka-with-go

A small Go project I built to understand Kafka by actually running it and
experimenting with the concepts that matter in real applications.

The project has two parts:

1. A Go application that publishes and consumes domain events through
   `Emitter` and `Listener` abstractions.
2. A hands-on Kafka lab using the Kafka CLI to explore partitions, message
   keys, ordering, consumer groups, rebalancing, and offsets. It runs
   independently of the Go code, so you can experiment with Kafka on its own.

Kafka runs locally in Docker using Kafka 3.9 in KRaft mode, so there is no
ZooKeeper involved.

The goal of this project is not to build a production-ready messaging library.
The goal is to understand how Kafka works and see its behaviour in practice.

---

## What I wanted to understand

While building this project, I wanted to answer some practical Kafka questions:

- What exactly is a partition?
- What happens when a topic has multiple partitions?
- How does Kafka decide which partition receives a message?
- What changes when a message has a key?
- How does Kafka guarantee ordering?
- What is a consumer group?
- What happens when another consumer joins the group?
- What happens when a consumer goes down?
- How do offsets work?
- How can messages be replayed?
- How should a Go application interact with Kafka?
- How can Kafka-specific code be kept out of business logic?

The lab below is there to answer those questions by actually running the
commands and looking at what Kafka does.

---

# Application design

The application doesn't talk to Sarama or Kafka directly from its business
logic.

Instead, it works with two abstractions:

```text
                  Application
                       │
              ┌────────┴────────┐
              ▼                 ▼
          Emitter            Listener
              │                 │
              └────────┬────────┘
                       ▼
                  Kafka / Sarama
```

The idea is simple:

> The application should deal with events, not Kafka implementation details.

## Emitter

Without an abstraction, application code would need to know about Sarama:

```go
message := &sarama.ProducerMessage{
    Topic: event.EventName(),
    Value: sarama.ByteEncoder(jsonBody),
}

producer.SendMessage(message)
```

Instead, the application only needs to say:

```go
err := emitter.Emit(event)
```

The Kafka-specific work happens inside the emitter:

```text
Application
    │
    │ Emit(EventCreated)
    ▼
  Emitter
    │
    │ serialize event
    │ select topic
    │ build Kafka message
    ▼
  Sarama
    │
    ▼
  Kafka
```

This keeps the application code independent of Sarama.

## Listener

The listener works in the opposite direction.

The application doesn't need to know about Kafka consumers, partitions,
offsets, or JSON deserialization.

It simply asks for events:

```go
events, errors, err := listener.Listen("event.created")
if err != nil {
    // handle error
}

for event := range events {
    // business logic
}
```

Internally:

```text
Kafka
  │
  ▼
Sarama Consumer
  │
  │ read message
  │ deserialize payload
  │ map event name to Go type
  ▼
Listener
  │
  ▼
Application
```

The boundary between the application and Kafka is therefore also a natural
place for things like:

- serialization/deserialization
- topic selection
- consumer configuration
- Kafka-specific error handling

The application doesn't need to know how those things are implemented.

---

# Why use an event envelope?

Messages are wrapped before they are sent to Kafka.

For example:

```go
type messageEnvelope struct {
    EventName string      `json:"eventName"`
    Payload   interface{} `json:"payload"`
}
```

The reason is that the payload itself doesn't tell the listener which Go type
it should deserialize into.

For example, this:

```json
{
  "id": "123",
  "name": "something"
}
```

doesn't tell the consumer whether it represents:

```text
EventCreatedEvent
LocationCreatedEvent
OrderCreatedEvent
...
```

The envelope carries the event name:

```json
{
  "eventName": "event.created",
  "payload": {
    "id": "123",
    "name": "something"
  }
}
```

The listener can then map:

```text
event.created
      │
      ▼
EventCreatedEvent
```

and return a normal Go event to the application.

---

# Running the project

## Prerequisites

You need:

- Docker
- Go
- Git

Kafka runs locally using the `apache/kafka:3.9.0` Docker image.

## 1. Start Kafka

From the project root:

```bash
cd kafka
docker compose up -d
```

Check that the broker is running:

```bash
docker ps
```

You can also follow the Kafka logs:

```bash
docker compose logs -f kafka
```

The Kafka setup is a single-node KRaft broker/controller.

There is no ZooKeeper:

```text
Kafka 3.9
   │
   ├── Broker
   │
   └── KRaft Controller
```

## 2. Configure the Go application

Go back to the project root:

```bash
cd ..
```

Copy the example environment file:

```bash
cp .env.example .env
```

The application uses:

```text
KAFKA_BROKERS=localhost:9092
KAFKA_TOPIC=event.created
```

Environment variables take precedence over values loaded from `.env`.

## 3. Run the application

The application's `main.go` is under `cmd/`, so run:

```bash
go run ./cmd
```

The application will:

1. Connect to Kafka.
2. Create the emitter.
3. Create the listener.
4. Publish an `EventCreatedEvent`.
5. Listen for `event.created`.
6. Receive the event back.
7. Deserialize it into the Go event type.

You should see output similar to:

```text
topic event.created has partitions: [0]
listening on event.created via brokers [localhost:9092]
emitted event event.created
received event event.created: &contracts.EventCreatedEvent{...}
```

The basic flow is:

```text
Go Application
      │
      │ Emit()
      ▼
   Emitter
      │
      ▼
    Kafka
      │
      ▼
   Listener
      │
      ▼
Go Event
```

---

# Kafka lab — runs entirely without the Go application

> **This section is independent of the Go code.**
> Every command below uses Kafka's own CLI tools inside the Docker container.
> Nothing here compiles, imports, or runs any Go — you can work through the whole
> lab without ever running `go run ./cmd`. The only prerequisite is a running
> broker (step 1).

The application itself is intentionally small.

The lab below is where I experiment with Kafka's behaviour: partitions, message
keys, ordering, consumer groups, rebalancing, and offsets.

The CLI tools act as a stand-in for application code. `kafka-console-producer.sh`
plays the role the emitter plays in Go; `kafka-console-consumer.sh` plays the role
of the listener. They are separate clients talking to the same broker — peers of
the Go application, not part of it:

```text
   HOST                                  CONTAINER
   go run ./cmd                          kafka-console-producer.sh
   (Go: emitter + listener)              kafka-console-consumer.sh
        │                                       │
        └────────────► Kafka broker ◄───────────┘
                    (the only shared thing)
```

The lab uses a separate `orders` topic so that it doesn't interfere with the
application's `event.created` topic. The two never see each other's messages.

All commands below assume Kafka is running.

The Kafka CLI is inside the Docker container:

```text
/opt/kafka/bin/
```

If you don't want to type the full path every time, you can create an alias:

```bash
alias kafka-cli='docker exec -it kafka /opt/kafka/bin'
```

Or use the complete commands shown below.

---

# 1. Start Kafka

```bash
cd kafka
docker compose up -d
```

Check the container:

```bash
docker ps
```

Follow the logs if needed:

```bash
docker compose logs -f kafka
```

This is a single-node Kafka cluster running in KRaft mode.

There is no ZooKeeper.

---

# 2. Create a topic with 3 partitions

Create the `orders` topic:

```bash
docker exec kafka /opt/kafka/bin/kafka-topics.sh \
  --bootstrap-server localhost:9092 \
  --create \
  --topic orders \
  --partitions 3 \
  --replication-factor 1
```

Describe it:

```bash
docker exec kafka /opt/kafka/bin/kafka-topics.sh \
  --bootstrap-server localhost:9092 \
  --describe \
  --topic orders
```

You should see something similar to:

```text
Topic: orders
PartitionCount: 3
ReplicationFactor: 1

Partition: 0
Partition: 1
Partition: 2
```

### What does this mean?

A partition is an ordered log.

A topic with three partitions looks roughly like:

```text
orders
├── partition 0
├── partition 1
└── partition 2
```

Partitions are also the unit of parallelism in Kafka.

A consumer group with three consumers can have all three partitions processed
in parallel:

```text
partition 0 ──→ consumer 1
partition 1 ──→ consumer 2
partition 2 ──→ consumer 3
```

With only one broker, the replication factor must be `1` because there is
nowhere else to store another replica.

One important rule:

> Partitions can be increased, but they cannot be decreased.

For example:

```bash
--alter --topic orders --partitions 5
```

can increase the topic from 3 to 5 partitions.

Increasing partitions can also affect how keys map to partitions, so changing
partition counts should be considered carefully.

---

# 3. Start a consumer group

Open another terminal and run:

```bash
docker exec -it kafka /opt/kafka/bin/kafka-console-consumer.sh \
  --bootstrap-server localhost:9092 \
  --topic orders \
  --group order-processors \
  --property print.partition=true \
  --property print.key=true
```

The important part is:

```text
--group order-processors
```

This tells Kafka that the consumer belongs to the
`order-processors` consumer group.

Kafka can then track the group's progress through the partitions.

---

# 4. Produce messages

Open another terminal:

```bash
docker exec -it kafka /opt/kafka/bin/kafka-console-producer.sh \
  --bootstrap-server localhost:9092 \
  --topic orders
```

Send a few messages:

```text
first
second
third
```

The consumer should receive them.

---

# 5. See where messages are going

Look at the partition information printed by the consumer.

You might see something like:

```text
Partition:1   null   first
Partition:1   null   second
Partition:1   null   third
```

All three messages happened to go to partition 1.

This is important:

> Without a key, the producer does not give you control over which partition
> receives a message.

Modern Kafka producers use a sticky partitioning strategy when there is no
key, which can keep a batch on one partition before switching to another.

The important point isn't that messages are "randomly spread one by one".
The important point is that **without a key, your application doesn't control
the partition assignment**.

---

# 6. Add a message key

Stop the producer with `Ctrl-C`.

Start it again with key parsing enabled:

```bash
docker exec -it kafka /opt/kafka/bin/kafka-console-producer.sh \
  --bootstrap-server localhost:9092 \
  --topic orders \
  --property parse.key=true \
  --property key.separator=:
```

Now send:

```text
order-1:created
order-2:created
order-1:paid
order-3:created
order-1:shipped
order-2:paid
```

The consumer will show both the key and partition.

You should notice that messages with the same key go to the same partition.

---

# 7. Demonstrate ordering

For example, you might see:

```text
Partition:1   order-1   created
Partition:1   order-1   paid
Partition:1   order-1   shipped

Partition:0   order-2   created
Partition:0   order-2   paid

Partition:0   order-3   created
```

The important part is:

```text
order-1
   │
   ├── created
   ├── paid
   └── shipped
```

All of those messages are on the same partition and therefore maintain their
order.

Kafka guarantees ordering **within a partition**, not across the entire topic.

That means Kafka does not guarantee an ordering such as:

```text
order-2 created
    ↓
order-1 paid
    ↓
order-3 created
```

because those messages may belong to different partitions.

The practical rule is:

> If events for the same entity must be processed in order, use a key that
> identifies that entity.

For example:

```go
func (e *EventCreatedEvent) PartitionKey() string {
    return e.ID
}
```

Then:

```text
event for entity A
      │
      ▼
   hash(ID)
      │
      ▼
partition 1

event for entity A
      │
      ▼
   hash(ID)
      │
      ▼
partition 1
```

All events for that entity stay on the same partition.

---

# 8. Start a second consumer

Open another terminal and start another consumer using the **same group**:

```bash
docker exec -it kafka /opt/kafka/bin/kafka-console-consumer.sh \
  --bootstrap-server localhost:9092 \
  --topic orders \
  --group order-processors \
  --property print.partition=true \
  --property print.key=true
```

Now there are two consumers in:

```text
order-processors
```

Kafka will distribute the partitions between them.

For example:

```text
partition 0 ──→ consumer 1
partition 1 ──→ consumer 2
partition 2 ──→ consumer 1
```

The exact assignment can vary.

---

# 9. See consumer-group rebalancing

Check the group:

```bash
docker exec kafka /opt/kafka/bin/kafka-consumer-groups.sh \
  --bootstrap-server localhost:9092 \
  --describe \
  --group order-processors
```

You should see the group members and their partition assignments.

Now stop one of the consumers with `Ctrl-C`.

Kafka detects that the consumer has left and rebalances the group.

The remaining consumer can take over the partitions.

Try starting the consumer again.

You can also start a fourth consumer.

Because the topic has only three partitions:

```text
3 partitions
    ↓
maximum 3 active consumers
    ↓
within this consumer group
```

The fourth consumer will have nothing to consume until a partition becomes
available.

This is one of the key Kafka scaling concepts:

> Within a consumer group, one partition is assigned to at most one consumer.

But different consumer groups are independent.

For example:

```text
                    orders
                  /        \
                 /          \
        order-processors    analytics
             group            group
              │                 │
          gets all          gets all
          messages          messages
```

Each group maintains its own position in the topic.

---

# 10. Understand offsets

An offset is basically a position within a partition.

Check the consumer group:

```bash
docker exec kafka /opt/kafka/bin/kafka-consumer-groups.sh \
  --bootstrap-server localhost:9092 \
  --describe \
  --group order-processors
```

You will see columns similar to:

```text
GROUP
TOPIC
PARTITION
CURRENT-OFFSET
LOG-END-OFFSET
LAG
```

For example:

```text
order-processors   orders   0   3   3   0
order-processors   orders   1   5   5   0
order-processors   orders   2   0   0   0
```

### CURRENT-OFFSET

The position the consumer group has committed.

### LOG-END-OFFSET

The current end of the partition.

### LAG

The difference between the two.

If:

```text
CURRENT-OFFSET = 10
LOG-END-OFFSET = 15
```

then:

```text
LAG = 5
```

That means the consumer group is five messages behind.

Consumer lag is one of the important metrics to monitor in a production Kafka
system.

---

# Kafka doesn't delete a message when it is consumed

This was another important thing I wanted to understand.

A Kafka message isn't normally removed just because a consumer read it.

Instead:

```text
Kafka topic
    │
    ├── message 0
    ├── message 1
    ├── message 2
    ├── message 3
    └── ...
```

The consumer group keeps track of where it is:

```text
order-processors
      │
      └── committed offset
```

Another consumer group can read the same messages independently.

This is one of the reasons Kafka behaves more like an event log than a
traditional queue.

---

# Replay messages

You can reset a group's offsets.

Make sure the consumer group has no active consumers first.

Then:

```bash
docker exec kafka /opt/kafka/bin/kafka-consumer-groups.sh \
  --bootstrap-server localhost:9092 \
  --group order-processors \
  --topic orders \
  --reset-offsets \
  --to-earliest \
  --execute
```

Start the consumer again.

It will read the messages from the beginning.

This is one of Kafka's useful properties:

> Messages can be replayed as long as they are still available according to
> the topic's retention policy.

---

# How the Go application currently differs

The CLI lab demonstrates consumer groups, committed offsets and rebalancing.

The current Go listener deliberately does not.

It currently uses Sarama's lower-level consumer API:

```text
Sarama Consumer
      │
      ├── ConsumePartition()
      └── read messages directly
```

It does not currently use:

```go
sarama.ConsumerGroup
```

Because of that, the Go application currently does not demonstrate:

- consumer-group rebalancing
- committed consumer-group offsets
- horizontal consumer scaling

Those concepts are demonstrated separately with the Kafka CLI.

The natural next step for the Go implementation would be moving the listener
to Sarama's `ConsumerGroup` API.

---

# Message keys in the Go application

The `Event` abstraction already has a `PartitionKey()` method:

```go
func (e *EventCreatedEvent) PartitionKey() string {
    return e.ID
}
```

The idea is that all events belonging to the same entity should use the same
Kafka key.

However, the current emitter does not yet use that value as the Kafka
message key.

The producer currently behaves roughly like:

```go
message := &sarama.ProducerMessage{
    Topic: event.EventName(),
    Value: sarama.ByteEncoder(jsonBody),
}
```

The next step would be:

```go
message := &sarama.ProducerMessage{
    Topic: event.EventName(),
    Key:   sarama.StringEncoder(event.PartitionKey()),
    Value: sarama.ByteEncoder(jsonBody),
}
```

With one partition this difference is invisible.

With multiple partitions it becomes important because the key determines the
partition assignment.

---

# Topic design

The current emitter uses the event name as the Kafka topic:

```text
EventName()
    │
    ▼
event.created
```

So the project currently follows a simple:

```text
one event type → one topic
```

approach.

For example:

```text
event.created
location.created
```

An alternative would be to use a smaller number of topics and put the event
type in the message envelope.

Both approaches have trade-offs.

Using separate topics can make things such as retention and access control
more specific to an event type, while using fewer topics can make topic
management simpler.

For this project, I chose separate topics because it keeps the example easy
to understand.

---

# Producer acknowledgements

The producer currently uses Sarama's default `RequiredAcks` configuration.

With:

```text
WaitForLocal
```

the leader acknowledges the message after writing it locally.

That is reasonable for this single-broker learning environment.

In a real multi-broker Kafka deployment, I would normally consider:

```text
WaitForAll
```

together with an appropriate replication factor and `min.insync.replicas`
configuration.

The exact durability configuration should depend on the application's
requirements.

---

# Project structure

The project is intentionally kept small:

```text
kafka-with-go/
│
├── cmd/
│   └── main.go
│
├── kafka/
│   ├── docker-compose.yml
│   └── docker-compose.cluster.yml
│
├── myevents/
│   ├── contracts/
│   │   └── event_created.go
│   │
│   └── lib/
│       └── msgqueue/
│           ├── event.go
│           ├── eventListener.go
│           │
│           └── kafka/
│               ├── emitter.go
│               ├── listener.go
│               └── payload.go
│
├── .env.example
├── .gitignore
├── go.mod
└── go.sum
```

`cmd/main.go` is currently the only executable, so there is no need to split
it into separate `producer`, `consumer`, and `admin` applications yet.

If the project grows, that can easily become:

```text
cmd/
├── producer/
│   └── main.go
├── consumer/
│   └── main.go
└── admin/
    └── main.go
```

---

# What's next?

There are a few things I want to explore next:

- Move the Go listener to `sarama.ConsumerGroup`.
- Add proper consumer-group offset handling.
- Use `PartitionKey()` when producing messages.
- Run a multi-broker KRaft cluster locally.
- Demonstrate replication and leader election.
- Add failure scenarios and see how Kafka behaves.
- Look at producer acknowledgements and delivery guarantees.
- Eventually run the same application against a managed Kafka service such
  as AWS MSK or GCP Managed Service for Apache Kafka.

The main thing I want this project to demonstrate is not just how to call a
Kafka API, but how Kafka's core concepts fit together:

```text
                Kafka
                  │
        ┌─────────┼─────────┐
        ▼         ▼         ▼
     Topics   Partitions  Replication
        │         │
        │         ▼
        │      Ordering
        │
        ▼
   Consumer Groups
        │
        ├── Offsets
        ├── Rebalancing
        └── Parallelism
```

The Go application then sits on top of those concepts and provides a cleaner
application-level interface through `Emitter` and `Listener`.

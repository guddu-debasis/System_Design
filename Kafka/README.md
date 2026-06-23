# 🚀 Apache Kafka Crash Course — Study Notes & Reference

> Based on: [Apache Kafka Crash Course | What is Kafka?](https://youtu.be/ZJJHm_bd9Zo?si=K7tExZExfH8f2wAU)

---

## 📌 Table of Contents

1. [What is Apache Kafka?](#what-is-apache-kafka)
2. [Why Kafka? — The Problem It Solves](#why-kafka--the-problem-it-solves)
3. [Core Architecture](#core-architecture)
4. [Core Concepts](#core-concepts)
   - [Topics](#1-topics)
   - [Partitions](#2-partitions)
   - [Brokers](#3-brokers)
   - [Producers](#4-producers)
   - [Consumers & Consumer Groups](#5-consumers--consumer-groups)
   - [Offsets](#6-offsets)
   - [Replication & Fault Tolerance](#7-replication--fault-tolerance)
   - [ZooKeeper / KRaft](#8-zookeeper--kraft)
5. [Kafka APIs](#kafka-apis)
6. [How Data Flows — End to End](#how-data-flows--end-to-end)
7. [Real-World Use Cases](#real-world-use-cases)
8. [Key Configuration Parameters](#key-configuration-parameters)
9. [Quick CLI Reference](#quick-cli-reference)
10. [Kafka vs Traditional Message Queues](#kafka-vs-traditional-message-queues)
11. [Interview Prep Cheatsheet](#interview-prep-cheatsheet)

---

## What is Apache Kafka?

Apache Kafka is an **open-source distributed event streaming platform** originally developed by LinkedIn and donated to the Apache Software Foundation. It is designed to handle **real-time data pipelines** and **streaming applications** at massive scale.

> **One-liner:** Kafka is a distributed, fault-tolerant, high-throughput publish-subscribe messaging system with durable storage.

**Key stats:**
- Handles **trillions of events per day**
- Latency as low as **2 milliseconds**
- Used by **80%+ of Fortune 100 companies**
- Written in **Scala and Java**

---

## Why Kafka? — The Problem It Solves

In modern architectures, data flows between many services simultaneously. Without a central event bus:

```
Service A ──────────────────────> Service B
         \──────────────────────> Service C
          \─────────────────────> Service D
           \────────────────────> Service E
```

This creates **tight coupling**, high complexity, and fragile pipelines.

**Kafka solves this** by acting as a central event hub:

```
Service A ──> [KAFKA] ──> Service B
Service B ──>         ──> Service C
                      ──> Service D
                      ──> Service E
```

Benefits:
- **Decoupled architecture** — producers and consumers are independent
- **Durable storage** — messages persist even after being consumed
- **Replay capability** — consumers can re-read past events
- **Horizontal scalability** — add brokers to scale out

---

## Core Architecture

```
┌────────────────────────────────────────────────────────────────┐
│                        KAFKA CLUSTER                           │
│                                                                │
│  ┌──────────┐    ┌──────────┐    ┌──────────┐                 │
│  │ Broker 1 │    │ Broker 2 │    │ Broker 3 │                 │
│  │          │    │          │    │          │                 │
│  │ Topic A  │    │ Topic A  │    │ Topic A  │                 │
│  │  P0 (L)  │    │  P1 (L)  │    │  P2 (L)  │                 │
│  │  P1 (R)  │    │  P2 (R)  │    │  P0 (R)  │                 │
│  └──────────┘    └──────────┘    └──────────┘                 │
│                                                                │
│                 ZooKeeper / KRaft (Metadata)                  │
└────────────────────────────────────────────────────────────────┘
        ▲                                    │
  [Producers]                          [Consumers]
  write events                         read events
```

> `L` = Leader Partition, `R` = Replica Partition

---

## Core Concepts

### 1. Topics

A **topic** is a named, ordered log of events — the fundamental unit of organization in Kafka.

- Think of it as a **category or feed** (e.g., `user-clicks`, `payment-events`, `order-updates`)
- Topics are **append-only** — producers write to the end, consumers read from any offset
- **Multi-producer and multi-subscriber** by default
- Events are **not deleted after consumption** — retention is time/size based (configurable)
- A topic has a **unique name** within a cluster

```
Topic: "user-clicks"
─────────────────────────────────────────────────
[offset 0] [offset 1] [offset 2] [offset 3] ────>
   click      login     purchase    logout
```

**Retention Policy:**
```
# Keep messages for 7 days (default)
log.retention.hours=168

# Or keep up to 1 GB per partition
log.retention.bytes=1073741824
```

---

### 2. Partitions

A **partition** is the unit of **parallelism and scalability** in Kafka. Every topic is split into one or more partitions.

- Each partition is an **immutable, ordered sequence** of messages
- Partitions live on **different brokers** — enabling distributed storage
- Messages with the **same key** always go to the **same partition** (ordering guarantee)
- Messages **without a key** are distributed **round-robin**
- More partitions = higher throughput (more parallelism)

```
Topic: "payments" with 3 partitions

Partition 0: [msg0] [msg3] [msg6] ...
Partition 1: [msg1] [msg4] [msg7] ...
Partition 2: [msg2] [msg5] [msg8] ...
             ──────────────────────>
                  (append only)
```

**Partition Key example:**
```javascript
// Same user_id always goes to same partition → order preserved per user
producer.send({
  topic: 'payments',
  key: 'user_123',       // partition key
  value: JSON.stringify(paymentEvent)
});
```

---

### 3. Brokers

A **broker** is a **Kafka server** — the backbone of the cluster.

- Receives messages from **producers**, stores them, and serves them to **consumers**
- Each broker manages a subset of **partition leaders and replicas**
- A cluster typically has **3+ brokers** in production
- Brokers are identified by a unique **broker ID**

```
Broker responsibilities:
  ✅ Store partition data on disk
  ✅ Handle producer write requests
  ✅ Handle consumer read requests
  ✅ Replicate data to follower brokers
  ✅ Participate in leader election
```

A **Kafka cluster** = collection of one or more brokers.

---

### 4. Producers

A **producer** is any application that **writes (publishes)** events to Kafka topics.

- Producers decide **which partition** to write to:
  - If a **key** is provided → hash(key) % numPartitions
  - If **no key** → round-robin
- Producers can configure **acknowledgement levels (`acks`)**:

| `acks` value | Meaning | Trade-off |
|---|---|---|
| `0` | Fire and forget | Fastest, no guarantee |
| `1` | Leader ACK only | Medium speed, some guarantee |
| `all` / `-1` | All ISR replicas ACK | Slowest, strongest guarantee |

```python
# Python producer example (confluent-kafka)
from confluent_kafka import Producer

producer = Producer({'bootstrap.servers': 'localhost:9092'})

producer.produce(
    topic='order-events',
    key='order_456',
    value='{"amount": 999, "currency": "INR"}'
)
producer.flush()
```

---

### 5. Consumers & Consumer Groups

A **consumer** reads (subscribes to) events from Kafka topics.

- Consumers **pull** messages (not pushed)
- Each consumer tracks its position using an **offset**
- Consumers can **replay** events from any offset

#### Consumer Groups

A **consumer group** is a set of consumers that collaborate to consume a topic.

- Each **partition** is assigned to **exactly one consumer** in the group
- This enables **parallel processing** across group members
- If a consumer crashes → Kafka **rebalances** and reassigns its partitions

```
Topic "orders" → 3 partitions

Consumer Group "order-processor":
  Consumer A → Partition 0
  Consumer B → Partition 1
  Consumer C → Partition 2

If Consumer C crashes:
  Consumer A → Partition 0
  Consumer B → Partition 1 + Partition 2  ← rebalanced
```

> **Rule:** Number of active consumers in a group ≤ Number of partitions. Extra consumers are idle.

---

### 6. Offsets

An **offset** is a sequential integer that uniquely identifies each message within a partition.

- Kafka stores committed offsets in an internal topic: `__consumer_offsets`
- Consumers can choose where to start:
  - `earliest` — read from the beginning
  - `latest` — read only new messages
  - specific offset — replay from a point in time

```
Partition 0 offsets:
  [0]  [1]  [2]  [3]  [4]  [5]
   ↑
Consumer last committed offset = 2
Next message to read = offset 3
```

---

### 7. Replication & Fault Tolerance

Kafka ensures **high availability** through partition replication.

- Every partition has one **Leader** and zero or more **Followers (replicas)**
- Only the **Leader** handles reads and writes
- Followers **sync** from the leader — called **In-Sync Replicas (ISR)**
- If the leader fails → one of the ISR followers becomes the new leader

**Replication Factor:**
```
replication.factor=3  →  3 copies of each partition across 3 different brokers
```

```
Partition 0:
  Broker 1 → LEADER  ← producers/consumers talk here
  Broker 2 → FOLLOWER (ISR)
  Broker 3 → FOLLOWER (ISR)

If Broker 1 goes down:
  Broker 2 → NEW LEADER (elected automatically)
  Broker 3 → FOLLOWER
```

**min.insync.replicas**: Minimum replicas that must ACK before a write is considered successful.
```
min.insync.replicas=2  +  acks=all  →  zero data loss guarantee
```

---

### 8. ZooKeeper / KRaft

Kafka historically used **Apache ZooKeeper** for cluster metadata management (broker registration, leader election, topic configs).

**KRaft (Kafka Raft)** — introduced in Kafka 2.8, GA in 3.3, **required in 4.0+**:
- Eliminates ZooKeeper dependency
- Kafka manages its own metadata via an internal `__cluster_metadata` topic
- Uses the **Raft consensus algorithm** for leader election
- Supports millions of partitions per cluster
- Simpler operations (one fewer system to manage)

---

## Kafka APIs

| API | Purpose |
|---|---|
| **Producer API** | Write events to topics |
| **Consumer API** | Read events from topics |
| **Streams API** | Real-time stream processing (filter, transform, aggregate, join) |
| **Connect API** | Import/export data from external systems (DBs, S3, Elasticsearch) |
| **Admin API** | Manage topics, brokers, configs programmatically |

---

## How Data Flows — End to End

```
1. Producer serializes message (JSON / Avro / Protobuf)
          │
2. Producer calculates partition (by key hash or round-robin)
          │
3. Producer sends to Broker (Leader of that partition)
          │
4. Leader writes to partition log on disk
          │
5. Leader replicates to follower brokers (ISR)
          │
6. Leader sends ACK back to producer (based on acks config)
          │
7. Consumer polls broker for new messages
          │
8. Broker returns messages from consumer's last committed offset
          │
9. Consumer processes message
          │
10. Consumer commits new offset to __consumer_offsets
```

---

## Real-World Use Cases

| Use Case | Example |
|---|---|
| **Activity Tracking** | LinkedIn tracking profile views, job clicks |
| **Real-time Analytics** | Dashboards showing live sales/metrics |
| **Log Aggregation** | Collecting logs from 100s of microservices |
| **Event Sourcing** | Recording every state change as an immutable event |
| **Microservice Messaging** | Async communication between services |
| **Stream Processing** | Fraud detection, recommendation engines |
| **Data Pipelines** | Moving data from DBs → Data Warehouse |
| **IoT Telemetry** | Sensor data from millions of devices |

---

## Key Configuration Parameters

### Producer

| Config | Description | Default |
|---|---|---|
| `bootstrap.servers` | Kafka broker addresses | — |
| `acks` | Acknowledgement level (`0`, `1`, `all`) | `1` |
| `retries` | Number of retry attempts | `2147483647` |
| `compression.type` | Message compression (`gzip`, `snappy`, `lz4`, `zstd`) | `none` |
| `batch.size` | Max bytes per batch | `16384` |
| `linger.ms` | Wait time to fill batch | `0` |

### Consumer

| Config | Description | Default |
|---|---|---|
| `bootstrap.servers` | Kafka broker addresses | — |
| `group.id` | Consumer group name | — |
| `auto.offset.reset` | Where to start (`earliest` / `latest`) | `latest` |
| `enable.auto.commit` | Auto-commit offsets | `true` |
| `max.poll.records` | Max records per poll | `500` |

### Topic / Broker

| Config | Description |
|---|---|
| `replication.factor` | Number of partition copies |
| `min.insync.replicas` | Min replicas that must ACK |
| `log.retention.hours` | How long to keep messages |
| `log.retention.bytes` | Max log size per partition |
| `num.partitions` | Default partition count for new topics |

---

## Quick CLI Reference

```bash
# Start ZooKeeper (pre-KRaft)
bin/zookeeper-server-start.sh config/zookeeper.properties

# Start Kafka Broker
bin/kafka-server-start.sh config/server.properties

# Create a topic
bin/kafka-topics.sh --create \
  --bootstrap-server localhost:9092 \
  --topic my-topic \
  --partitions 3 \
  --replication-factor 1

# List topics
bin/kafka-topics.sh --list --bootstrap-server localhost:9092

# Describe a topic
bin/kafka-topics.sh --describe --topic my-topic --bootstrap-server localhost:9092

# Start a console producer
bin/kafka-console-producer.sh \
  --topic my-topic \
  --bootstrap-server localhost:9092

# Start a console consumer (from beginning)
bin/kafka-console-consumer.sh \
  --topic my-topic \
  --from-beginning \
  --bootstrap-server localhost:9092

# Consumer with group
bin/kafka-console-consumer.sh \
  --topic my-topic \
  --group my-consumer-group \
  --bootstrap-server localhost:9092

# Check consumer group lag
bin/kafka-consumer-groups.sh \
  --bootstrap-server localhost:9092 \
  --describe --group my-consumer-group
```

---

## Kafka vs Traditional Message Queues

| Feature | Kafka | RabbitMQ / SQS |
|---|---|---|
| **Message Retention** | Configurable (days/weeks) | Deleted after consumption |
| **Replay** | ✅ Yes (by offset) | ❌ No |
| **Throughput** | Millions/sec | Thousands/sec |
| **Ordering** | Per-partition ordering | Queue-level ordering |
| **Consumer Model** | Pull | Push |
| **Scalability** | Horizontal (add brokers) | Limited |
| **Use Case** | Event streaming, pipelines | Task queues, RPC |

---

## Interview Prep Cheatsheet

**Q: What is Kafka?**
> Kafka is a distributed event streaming platform that provides high-throughput, fault-tolerant, real-time data pipelines. It uses a publish-subscribe model where producers write to topics and consumers read from them.

**Q: What is a Kafka partition?**
> A partition is an ordered, immutable sequence of messages that forms part of a topic. Partitions enable parallelism — multiple consumers can read from different partitions simultaneously. Messages with the same key always go to the same partition, guaranteeing ordering per key.

**Q: What is a consumer group?**
> A group of consumers that share the work of consuming a topic. Each partition is consumed by exactly one consumer within the group, enabling parallel processing. Kafka rebalances partition assignments when group membership changes.

**Q: What is an offset?**
> A sequential ID assigned to each message in a partition. Consumers track their progress using offsets. Kafka stores committed offsets in the internal `__consumer_offsets` topic.

**Q: How does Kafka ensure fault tolerance?**
> Through partition replication. Each partition has a leader and follower replicas. If the leader fails, a follower from the ISR (In-Sync Replicas) is elected as the new leader automatically.

**Q: What is the difference between `acks=1` and `acks=all`?**
> `acks=1` — only the leader broker needs to ACK the write. Fast but not fully safe.
> `acks=all` — all in-sync replicas must ACK. Slower but guarantees no data loss even if brokers fail.

**Q: What is KRaft?**
> KRaft (Kafka Raft) is Kafka's built-in metadata management system that replaces ZooKeeper. It uses the Raft consensus protocol and stores cluster metadata in an internal topic, simplifying Kafka deployments.

**Q: What happens when a consumer in a group crashes?**
> Kafka detects it via missed heartbeats (~10 sec timeout), marks it dead, and triggers a **group rebalance** — redistributing its partitions to the remaining active consumers. Kafka resumes from the last committed offset so no messages are lost.

---

## 📚 Further Learning

- [Apache Kafka Official Docs](https://kafka.apache.org/documentation/)
- [Confluent Kafka Tutorials](https://developer.confluent.io/)
- [Conduktor Kafka Glossary](https://www.conduktor.io/kafka/)
- [Kafka Streams Guide](https://kafka.apache.org/documentation/streams/)
- [KRaft Mode Documentation](https://kafka.apache.org/documentation/#kraft)

---

*Notes prepared from the Kafka Crash Course by Piyush Garg.*
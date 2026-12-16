# MQ (Distributed Message Queue) - Technical Knowledge Base

A comprehensive guide to understanding the MQ distributed message queue for interviews and resume discussions.

---

## Table of Contents

1. [Project Overview](#1-project-overview)
2. [System Architecture](#2-system-architecture)
3. [Technology Stack](#3-technology-stack)
4. [Core Concepts](#4-core-concepts)
5. [Key Components Deep Dive](#5-key-components-deep-dive)
6. [Design Patterns & Algorithms](#6-design-patterns--algorithms)
7. [API Endpoints](#7-api-endpoints)
8. [Benchmark Results](#8-benchmark-results)
9. [Interview Talking Points](#9-interview-talking-points)
10. [Quick Reference](#10-quick-reference)

---

## 1. Project Overview

### What is MQ?

MQ is a **Kafka-like distributed message queue** built in Go from scratch. It implements core distributed systems concepts including:

- **Message persistence** with Write-Ahead Log (WAL)
- **Raft consensus** for leader election and log replication
- **Consumer groups** with automatic partition rebalancing
- **Replication** with In-Sync Replicas (ISR)
- **gRPC + REST APIs** for client communication

### Why Build a Message Queue?

Message queues are fundamental to modern distributed systems because they:

- **Decouple producers and consumers** - Services can communicate without being online at the same time
- **Enable async processing** - Handle bursts of traffic without overwhelming downstream services
- **Provide reliability** - Messages are persisted until successfully processed
- **Enable scaling** - Add consumers to increase throughput

### Key Achievements

- **46,000 messages/second** throughput
- **1ms p99 latency**
- Full Raft consensus implementation
- Consumer group coordination with rebalancing

---

## 2. System Architecture

### High-Level Architecture

```
┌─────────────────────────────────────────────────────────────────────────┐
│                           CLIENTS                                        │
│  ┌─────────────┐  ┌─────────────┐  ┌─────────────┐  ┌─────────────┐     │
│  │  Producer  │  │  Consumer   │  │    CLI     │  │  REST API   │     │
│  │   (Go)     │  │   (Go)      │  │  (Tool)    │  │  (Gateway)  │     │
│  └──────┬──────┘  └──────┬──────┘  └──────┬──────┘  └──────┬──────┘     │
└─────────┼────────────────┼────────────────┼────────────────┼──────────┘
          │                │                │                │
          │    gRPC       │    gRPC       │    gRPC        │   HTTP
          ▼                ▼                ▼                ▼
┌─────────────────────────────────────────────────────────────────────────┐
│                      BROKER CLUSTER                                      │
│                                                                          │
│  ┌─────────────┐     ┌─────────────┐     ┌─────────────┐                │
│  │  Broker 1  │◄───►│  Broker 2  │◄───►│  Broker 3  │                │
│  │  (Leader)  │     │  (Follower)│     │  (Follower)│                │
│  └──────┬──────┘     └──────┬──────┘     └──────┬──────┘                │
│         │                   │                   │                        │
│         └───────────────────┴───────────────────┘                        │
│                             │                                            │
│                             ▼                                            │
│  ┌─────────────────────────────────────────────────────────────────┐    │
│  │                    STORAGE LAYER (WAL)                          │    │
│  │  • Append-only log files                                        │    │
│  │  • Segment-based (default 1GB per segment)                     │    │
│  │  • Index files for fast lookups                                │    │
│  └─────────────────────────────────────────────────────────────────┘    │
└─────────────────────────────────────────────────────────────────────────┘
```

### Message Flow

```
Producer                    Broker                    Consumer
    │                         │                         │
    │──── Create Message ────►│                         │
    │                         │──── Persist to WAL ────►│
    │                         │                         │
    │                         │──── Ack (based on acks)─►│
    │                         │                         │
    │                    (Replicate                   │
    │                     to followers                │
    │                      via Raft)                  │
```

---

## 3. Technology Stack

| Technology | Purpose |
|------------|---------|
| **Go 1.21+** | Primary language |
| **gRPC** | High-performance RPC |
| **Protocol Buffers** | Serialization |
| **Raft (custom impl)** | Consensus |
| **WAL (custom impl)** | Message persistence |

---

## 4. Core Concepts

### 4.1 Topics and Partitions

A topic is split into multiple partitions, each an ordered, immutable sequence of messages.

### 4.2 Producers and Acknowledgments

| Acks | Behavior | Durability |
|------|----------|------------|
| **0** | Fire and forget | Lowest, Fastest |
| **1** | Wait for leader | Medium |
| **-1** (all) | Wait for all ISR | Highest, Slowest |

### 4.3 Consumer Groups

Multiple consumers form a group to share partition workload. Partitions are redistributed on join/leave (rebalancing).

### 4.4 Offsets

Each message has a unique offset within its partition. Consumers track position via committed offsets.

### 4.5 Replication and ISR

In-Sync Replicas (ISR) are followers fully caught up with leader. High Watermark (HW) is max offset replicated to all ISR.

---

## 5. Key Components Deep Dive

### 5.1 Write-Ahead Log (WAL) - `internal/storage/wal.go`

Segment-based append-only storage:
- `.log` files contain messages
- `.index` files for offset lookups (sparse)
- `.timeidx` files for timestamp lookups

### 5.2 Raft Consensus - `internal/raft/node.go`

**States**: Follower → Candidate → Leader

**Leader Election**:
1. Follower timeout → become Candidate
2. Request votes from others
3. Majority votes → become Leader

**Log Replication**:
1. Leader receives command → append to log
2. Send AppendEntries to followers
3. Majority ACK → mark committed, apply

### 5.3 Consumer Coordinator - `internal/consumer/coordinator.go`

Manages group membership and partition assignment. Triggers rebalancing on consumer join/leave.

### 5.4 Replicator - `internal/broker/replicator.go`

Pull-based replication: followers fetch from leader. Tracks ISR and High Watermark.

---

## 6. Design Patterns & Algorithms

### 6.1 Leader Election
- Randomized timeout prevents split votes
- Term-based voting ensures safety

### 6.2 Log Replication
- AppendEntries consistency check validates follower logs
- Conflict resolution via log truncation

### 6.3 Consumer Offset Management
- Auto-commit vs manual commit
- At-least-once vs exactly-once semantics

---

## 7. API Endpoints

### REST API (Gateway)

| Method | Endpoint | Description |
|--------|----------|-------------|
| POST | `/v1/topics` | Create topic |
| GET | `/v1/topics` | List topics |
| DELETE | `/v1/topics/{topic}` | Delete topic |
| POST | `/v1/topics/{topic}/messages` | Produce message |
| GET | `/v1/topics/{topic}/partitions/{p}/messages` | Consume |
| POST | `/v1/groups/{groupId}/join` | Join group |
| POST | `/v1/groups/{groupId}/sync` | Sync assignments |
| POST | `/v1/groups/{groupId}/heartbeat` | Heartbeat |
| POST | `/v1/groups/{groupId}/leave` | Leave group |
| POST | `/v1/groups/{groupId}/offsets` | Commit offset |

---

## 8. Benchmark Results

| Ack Level | Throughput | p99 Latency |
|-----------|------------|-------------|
| 0 | **46,098 msg/s** | 1.12 ms |
| 1 | 42,889 msg/s | 1.02 ms |
| -1 | 42,050 msg/s | 1.18 ms |

Test: 512 byte messages, 20 concurrent producers, 50k total

---

## 9. Interview Talking Points

### "Tell me about the project"

> "MQ is a distributed message queue I built from scratch in Go, similar to Apache Kafka. It allows services to communicate asynchronously through topics and partitions.

> I implemented:
> - **Write-Ahead Log** for durable message persistence
> - **Raft consensus** for leader election and log replication
> - **Consumer groups** with automatic partition rebalancing
> - **ISR** for configurable durability

> Achieves 46,000 messages/second with 1ms p99 latency."

### "Why build a message queue from scratch?"

> "I wanted to deeply understand distributed systems concepts:
> - **Consensus** - How do brokers agree on the leader?
> - **Replication** - How do followers stay in sync?
> - **Ordering** - How to ensure message order?
> - **Durability** - How to guarantee no message loss?

> These are the same problems Kafka solves. The educational value was immense."

### "How does Raft work?"

> "I implemented Raft with three states: Follower, Candidate, and Leader.

> **Leader election**: When a follower doesn't hear from leader for a random timeout, it becomes Candidate, increments term, requests votes. Majority wins.

> **Log replication**: Leader receives commands, appends to log, sends AppendEntries. Once majority ACKs, entry is committed and applied.

> Randomized timeouts prevent split votes."

### "How do consumer groups work?"

> "Multiple consumers form a group to share partition workload.

> **Rebalance** happens on join/leave:
> 1. Coordinator stops all consumers
> 2. Recalculate assignments (range or round-robin)
> 3. Notify new assignments
> 4. Resume from committed offsets

> Each consumer tracks its offset and periodically commits."

### "Acks=0 vs acks=1 vs acks=-1?"

> "**acks=0**: Fire-and-forget. Fastest, can lose messages.

> **acks=1**: Wait for leader acknowledgment. Balance of speed and durability.

> **acks=-1** (all): Wait for all In-Sync Replicas. Slowest, guarantees replication to majority.

> Same tradeoff as Kafka - durability vs latency."

### "Message ordering?"

> "Guaranteed within a partition, not across partitions.

> Within partition: sequential offsets, processed in order.

> For related messages: use **key** - same key → same partition → ordered."

### "Broker fails?"

> "1. Leader fails, followers miss heartbeats
> 2. Election timeout triggers
> 3. New leader elected from ISR
> 4. Producers/consumers reconnect
> 5. Failed broker restarts as follower

> Messages depend on acks setting."

### "High Watermark?"

> "HW is offset replicated to ALL In-Sync Replicas.

> Only messages up to HW exposed to consumers.

> Guarantees durability: if leader fails, any follower with HW has all committed messages."

### "WAL implementation?"

> "Segment-based Write-Ahead Log:
> - Append to active segment
> - New segment at 1GB limit
> - Sparse index for offset lookups
> - Binary search index, scan log

> Sequential writes = fast, random access = flexible."

### "Why Go?"

> "1. **Goroutines** - Handle thousands of connections
> 2. **Channels** - Clean communication
> 3. **Performance** - Native code, very fast
> 4. **Simplicity** - Easy deployment
> 5. **gRPC** - First-class protobuf support

> Same reasons Docker, Kubernetes use Go."

---

## 10. Quick Reference

| Term | Definition |
|------|------------|
| **Topic** | Named channel for messages |
| **Partition** | Ordered message sequence |
| **Offset** | Unique message sequence number |
| **Producer** | Publishes messages |
| **Consumer** | Reads messages |
| **Consumer Group** | Shared partition workload |
| **Broker** | Stores and serves messages |
| **Leader** | Handles reads/writes for partition |
| **Follower** | Replicates from leader |
| **ISR** | In-Sync Replicas |
| **HW** | High Watermark |
| **WAL** | Write-Ahead Log |
| **Raft** | Consensus algorithm |
| **Acks** | Acknowledgment level |

---

## Running the Project

```bash
# Start broker
go run ./cmd/broker -id=1 -port=9001 -data=./data

# Start gateway
go run ./cmd/gateway

# CLI
go run ./cmd/cli

# Benchmark
go run ./cmd/benchmark -brokers=localhost:9001 -count=50000
```

- Swagger: http://localhost:8080/swagger/
- REST: http://localhost:8080/v1/

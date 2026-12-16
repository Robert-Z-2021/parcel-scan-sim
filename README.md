# Parcel Scanner Simulator

Event-driven parcel scan pipeline built for fun with **Kotlin**, **Java**, **Scala**, and **Apache Kafka 4.4.0**. It models synthetic handheld barcode scans, catches accidental double-trigger pulls, and aggregates live parcel status counts across three JVM services in a single Gradle multi-project workspace.

> All tracking numbers, scan IDs, and facility codes (`HUB-AUS-01`, `STA-SAT-04`) are 100% synthetic.

## Architecture

```text
scanner-sim-kt (Kotlin)
  └─ publishes raw scans keyed by trackingNumber ──► [ parcel.scans.raw ]
                                                            │
state-engine-java (Java)                                    ▼
  ├─ drops duplicate scanId trigger pulls
  └─ publishes validated transitions ──────────────► [ parcel.state.updated ]
                                                            │
stream-metrics-scala (Scala + Kafka Streams)                ▼
  └─ counts live totals per parcel status
```

## Project Layout

- `scanner-sim-kt/` — Kotlin producer simulating handheld scan bursts (including a duplicate `SCN-102` trigger pull).
- `state-engine-java/` — Java consumer/producer deduplicating scans by `scanId` and emitting state updates.
- `stream-metrics-scala/` — Scala Kafka Streams job counting live occurrences of each parcel status.

## Prerequisites

- **Java 21** (Temurin x64 on Intel macOS)
- **Apache Kafka 4.4.0** (Scala 2.13 binary archive)
- Gradle wrapper (`./gradlew`) is included in the repository.

## Quickstart (4 Terminal Tabs)

### 1. Start Kafka & Create Topics (Tab 1)

```zsh
export KAFKA_HEAP_OPTS="-Xmx512M -Xms512M"

bin/kafka-storage.sh format --standalone \
  -t "\$(bin/kafka-storage.sh random-uuid)" \
  -c config/server.properties

bin/kafka-server-start.sh config/server.properties
```

Create the topics once:

```zsh
bin/kafka-topics.sh --bootstrap-server localhost:9092 \
  --create --topic parcel.scans.raw --partitions 3 --replication-factor 1

bin/kafka-topics.sh --bootstrap-server localhost:9092 \
  --create --topic parcel.state.updated --partitions 3 --replication-factor 1

bin/kafka-topics.sh --bootstrap-server localhost:9092 \
  --create --topic parcel.exceptions --partitions 3 --replication-factor 1
```

### 2. Run the Three JVM Services (Tabs 2–4)

Start the two downstream consumers before firing the scanner burst (`state-engine-java` starts from `latest`):

```zsh
# Tab 2 — Scala Kafka Streams metrics
./gradlew :stream-metrics-scala:run --console=plain

# Tab 3 — Java deduplication engine
./gradlew :state-engine-java:run --console=plain

# Tab 4 — Kotlin handheld scanner burst
./gradlew :scanner-sim-kt:run --console=plain
```

## Completed Protocol Experiments

- Enforce valid parcel state transitions and route impossible jumps (`TRK-90003`) to `parcel.exceptions` as `INVALID_TRANSITION`
- Handle delayed offline trailer flushes (`TRK-90004`) ordered by `eventTime` instead of arrival time
- Detect facility misloads (`TRK-90005` scanned at `HUB-DFW-02` instead of `HUB-AUS-01`) and route them to `parcel.exceptions` as `MISLOAD_FACILITY`

## Planned Protocol Experiments

- Consume `parcel.exceptions` in `stream-metrics-scala` to count `INVALID_TRANSITION` and `MISLOAD_FACILITY` alerts alongside live status totals
- Validate both facility code and assigned trailer ID before `LINEHAUL_DEPARTED`
- Catch rapid double-trigger rescans that generate distinct `scanId` values within a short millisecond window
- Replace in-memory state maps with persistent state stores and compare JSON against compact Avro or Protobuf micro-batches

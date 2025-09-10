# Kafka Time Wheel

Kafka Time Wheel is an open source implementation of the hierarchical time-wheel pattern for delayed message delivery and timer management in distributed systems based on Apache Kafka.

## About the Hierarchical Time-Wheel Pattern
A hierarchical time-wheel is a data structure and algorithm that enables efficient management of a large number of timers with different expiration times. Instead of storing all timers in a single queue, they are distributed across "wheels," each responsible for a specific time range. This approach allows:
- Scalable processing of millions of timers.
- Reduced load on brokers and consumers.
- Accurate and timely message delivery.

## How It Works
- Delayed messages are placed into special Kafka topics, each representing a specific wheel and segment (slot).
- The `chronos` application (located in `cmd/chronos`) periodically deactivates the previous segment and activates the next segment of the wheel as time advances.
- When a segment is activated, all messages in that segment must be processed within the corresponding period.
- Each wheel is defined by the topic name and determines the frequency of segment switching.
- Each wheel must contain at least two segments.
- There is no centralized node; all nodes synchronize by time.
- Each wheel segment is a separate topic, which can be scaled independently if needed. You can also run multiple instances of the application for scalability and fault tolerance.

## Topic Naming Requirements
**It is mandatory to use the following topic naming pattern:**

```
_timewheel.wheel.<granularity>.data.<segment_number>
```

- `<segment_number>` — the number of the segment in the wheel (integer, must start from 0 and increment by 1 for each next segment).
- `<granularity>` — time unit for the wheel segment: `s` (seconds), `m` (minutes), `h` (hours), `d` (days).

**Examples:**
- `_timewheel.wheel.1m.data.0`
- `_timewheel.wheel.1m.data.1`
- `_timewheel.wheel.1m.data.2`
- `_timewheel.wheel.1m.data.3`
- `_timewheel.wheel.20m.data.0`
- `_timewheel.wheel.20m.data.1`
- `_timewheel.wheel.1h.data.0`
- `_timewheel.wheel.1h.data.1`

The topic name uniquely determines which wheel and segment it belongs to. The system relies on this naming convention for correct operation.

## Getting Started
1. **Clone the repository:**
   ```sh
   git clone https://github.com/bolthen/kafka-time-wheel.git
   cd kafka-time-wheel
   ```
2. **Configure environment variables** (see `internal/config/envconfig.go`).
3. **Build and run the application:**
   ```sh
   go build -o main.exe ./cmd/chronos
   ./main.exe
   ```
4. **Create the required Kafka topics** according to the naming pattern above.
5. **It is recommended to use the package from `pkg/wheelmsg` to pack your Kafka message for the correct topic and headers just before sending, since the appropriate wheel is determined based on the current time (`time.Now`).**

## Additional Information
- Example usage and test message generation can be found in `examples/generator`.
- Configuration parameters are described in `internal/config/envconfig.go`.
- You can scale the system by increasing the number of topic partitions or running multiple instances of the application.

---

**Kafka Time Wheel** — a reliable solution for delayed delivery and timing in distributed systems.

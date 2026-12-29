# Redis-using-Python

A lightweight, high-performance Redis-compatible server implemented in Python. It features an incremental RESP (REdis Serialization Protocol) stream parser and an event-loop-driven networking layer with support for command pipelining.

---

## Features

- **RESP Protocol Parsing:** Incremental stream parser capable of decoding pipelined command batches in a single event-loop tick.
- **Core Commands:** Fast in-memory `SET` and `GET` operations.
- **Pipelining Support:** Eliminates per-command TCP round-trip overhead for high-throughput workloads (~11x throughput gain).
- **Local Benchmarking:** Includes `benchmark.py` for measuring sequential and pipelined throughput and latency.

---

## Performance Benchmarks

Measured locally against `127.0.0.1:6379` over 10,000 operations (`python3 benchmark.py`):

| Workload | Throughput (ops/sec) | p50 Latency | p99 Latency |
| :--- | ---: | ---: | ---: |
| **SET (Sequential)** | 20,123 ops/sec | 0.046 ms | 0.096 ms |
| **GET (Sequential)** | 21,197 ops/sec | 0.045 ms | 0.060 ms |
| **SET (Pipeline = 50)** | 232,831 ops/sec | — | — |
| **GET (Pipeline = 50)** | 269,895 ops/sec | — | — |

*Pipelining eliminates per-command TCP round-trip overhead (`~11x` throughput gain), allowing the incremental RESP stream parser to decode batches in a single event-loop tick.*

---

## Getting Started

### Prerequisites

- Python 3.8+

### Running Benchmarks

With the server listening on `127.0.0.1:6379`, run the included benchmark suite:

```bash
python3 benchmark.py

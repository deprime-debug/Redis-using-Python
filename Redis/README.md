## Performance Benchmarks

Measured locally against `127.0.0.1:6379` over 10,000 operations (`python3 benchmark.py`):

| Workload | Throughput (ops/sec) | p50 Latency | p99 Latency |
| :--- | ---: | ---: | ---: |
| **SET (Sequential)** | 20,123 ops/sec | 0.046 ms | 0.096 ms |
| **GET (Sequential)** | 21,197 ops/sec | 0.045 ms | 0.060 ms |
| **SET (Pipeline = 50)** | 232,831 ops/sec | — | — |
| **GET (Pipeline = 50)** | 269,895 ops/sec | — | — |

*Pipelining eliminates per-command TCP round-trip overhead (`~11x` throughput gain), allowing the incremental RESP stream parser to decode batches in a single event-loop tick.*

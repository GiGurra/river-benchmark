# River Benchmark

Benchmarks for [River](https://github.com/riverqueue/river), a fast and reliable background job library for Go backed by PostgreSQL.

## Requirements

- Go 1.21+
- Docker (for testcontainers)

## Running Benchmarks

Run all benchmarks:

```bash
go test -bench=. -benchtime=1000x -timeout=30m
```

Run specific benchmarks:

```bash
# Insert throughput (single goroutine)
go test -bench=BenchmarkRiverInsert -benchtime=10000x

# Batch insert throughput
go test -bench=BenchmarkRiverInsertBatch -benchtime=10000x

# End-to-end (insert + process) with varying worker counts
go test -bench=BenchmarkRiverE2E -benchtime=1000x

# Concurrent insert with varying goroutine counts
go test -bench=BenchmarkRiverConcurrentInsert -benchtime=10000x
```

## Benchmarks

| Benchmark | Description |
|-----------|-------------|
| `BenchmarkRiverInsert` | Single-goroutine job insertion |
| `BenchmarkRiverInsertBatch` | Batch job insertion (100 jobs per batch) |
| `BenchmarkRiverE2E` | End-to-end: insert jobs then process them (1, 10, 50, 100 workers) |
| `BenchmarkRiverConcurrentInsert` | Concurrent job insertion (1, 5, 10, 20 goroutines) |

## Output

Benchmarks report `jobs/sec` as a custom metric in addition to standard Go benchmark output.

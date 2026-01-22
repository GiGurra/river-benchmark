package main

import (
	"context"
	"fmt"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/riverqueue/river"
	"github.com/riverqueue/river/riverdriver/riverpgxv5"
	"github.com/riverqueue/river/rivermigrate"
	"github.com/testcontainers/testcontainers-go"
	"github.com/testcontainers/testcontainers-go/modules/postgres"
	"github.com/testcontainers/testcontainers-go/wait"
)

// BenchmarkJobArgs is a simple job that does minimal work
type BenchmarkJobArgs struct {
	ID int `json:"id"`
}

func (BenchmarkJobArgs) Kind() string { return "benchmark" }

// BenchmarkWorker processes benchmark jobs
type BenchmarkWorker struct {
	river.WorkerDefaults[BenchmarkJobArgs]
	processed atomic.Int64
	done      chan struct{}
	target    int64
}

func (w *BenchmarkWorker) Work(ctx context.Context, job *river.Job[BenchmarkJobArgs]) error {
	count := w.processed.Add(1)
	if count >= w.target {
		select {
		case <-w.done:
		default:
			close(w.done)
		}
	}
	return nil
}

// setupPostgres creates a PostgreSQL container for testing
func setupPostgres(ctx context.Context) (*postgres.PostgresContainer, *pgxpool.Pool, error) {
	container, err := postgres.Run(ctx,
		"postgres:16-alpine",
		postgres.WithDatabase("river_benchmark"),
		postgres.WithUsername("postgres"),
		postgres.WithPassword("postgres"),
		testcontainers.WithWaitStrategy(
			wait.ForLog("database system is ready to accept connections").
				WithOccurrence(2).
				WithStartupTimeout(30*time.Second),
		),
	)
	if err != nil {
		return nil, nil, fmt.Errorf("failed to start postgres container: %w", err)
	}

	connStr, err := container.ConnectionString(ctx, "sslmode=disable")
	if err != nil {
		container.Terminate(ctx)
		return nil, nil, fmt.Errorf("failed to get connection string: %w", err)
	}

	pool, err := pgxpool.New(ctx, connStr)
	if err != nil {
		container.Terminate(ctx)
		return nil, nil, fmt.Errorf("failed to create pool: %w", err)
	}

	// Run River migrations
	migrator, err := rivermigrate.New(riverpgxv5.New(pool), nil)
	if err != nil {
		pool.Close()
		container.Terminate(ctx)
		return nil, nil, fmt.Errorf("failed to create migrator: %w", err)
	}

	_, err = migrator.Migrate(ctx, rivermigrate.DirectionUp, nil)
	if err != nil {
		pool.Close()
		container.Terminate(ctx)
		return nil, nil, fmt.Errorf("failed to run migrations: %w", err)
	}

	return container, pool, nil
}

// BenchmarkRiverInsert benchmarks job insertion throughput
func BenchmarkRiverInsert(b *testing.B) {
	ctx := context.Background()

	container, pool, err := setupPostgres(ctx)
	if err != nil {
		b.Fatalf("failed to setup postgres: %v", err)
	}
	defer container.Terminate(ctx)
	defer pool.Close()

	workers := river.NewWorkers()
	river.AddWorker(workers, &BenchmarkWorker{done: make(chan struct{}), target: int64(b.N)})

	client, err := river.NewClient(riverpgxv5.New(pool), &river.Config{
		Queues: map[string]river.QueueConfig{
			river.QueueDefault: {MaxWorkers: 0}, // No workers, just insert
		},
		Workers: workers,
	})
	if err != nil {
		b.Fatalf("failed to create river client: %v", err)
	}

	if err := client.Start(ctx); err != nil {
		b.Fatalf("failed to start client: %v", err)
	}
	defer client.Stop(ctx)

	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		_, err := client.Insert(ctx, BenchmarkJobArgs{ID: i}, nil)
		if err != nil {
			b.Fatalf("failed to insert job: %v", err)
		}
	}
	b.StopTimer()

	b.ReportMetric(float64(b.N)/b.Elapsed().Seconds(), "jobs/sec")
}

// BenchmarkRiverInsertBatch benchmarks batch job insertion
func BenchmarkRiverInsertBatch(b *testing.B) {
	ctx := context.Background()

	container, pool, err := setupPostgres(ctx)
	if err != nil {
		b.Fatalf("failed to setup postgres: %v", err)
	}
	defer container.Terminate(ctx)
	defer pool.Close()

	workers := river.NewWorkers()
	river.AddWorker(workers, &BenchmarkWorker{done: make(chan struct{}), target: int64(b.N)})

	client, err := river.NewClient(riverpgxv5.New(pool), &river.Config{
		Queues: map[string]river.QueueConfig{
			river.QueueDefault: {MaxWorkers: 0},
		},
		Workers: workers,
	})
	if err != nil {
		b.Fatalf("failed to create river client: %v", err)
	}

	if err := client.Start(ctx); err != nil {
		b.Fatalf("failed to start client: %v", err)
	}
	defer client.Stop(ctx)

	batchSize := 100
	b.ResetTimer()

	for i := 0; i < b.N; i += batchSize {
		count := min(batchSize, b.N-i)
		params := make([]river.InsertManyParams, count)
		for j := 0; j < count; j++ {
			params[j] = river.InsertManyParams{Args: BenchmarkJobArgs{ID: i + j}}
		}
		_, err := client.InsertMany(ctx, params)
		if err != nil {
			b.Fatalf("failed to insert batch: %v", err)
		}
	}
	b.StopTimer()

	b.ReportMetric(float64(b.N)/b.Elapsed().Seconds(), "jobs/sec")
}

// BenchmarkRiverE2E benchmarks end-to-end job processing (insert + work)
func BenchmarkRiverE2E(b *testing.B) {
	for _, workerCount := range []int{1, 10, 50, 100} {
		b.Run(fmt.Sprintf("workers=%d", workerCount), func(b *testing.B) {
			ctx := context.Background()

			container, pool, err := setupPostgres(ctx)
			if err != nil {
				b.Fatalf("failed to setup postgres: %v", err)
			}
			defer container.Terminate(ctx)
			defer pool.Close()

			worker := &BenchmarkWorker{
				done:   make(chan struct{}),
				target: int64(b.N),
			}

			workers := river.NewWorkers()
			river.AddWorker(workers, worker)

			client, err := river.NewClient(riverpgxv5.New(pool), &river.Config{
				Queues: map[string]river.QueueConfig{
					river.QueueDefault: {MaxWorkers: workerCount},
				},
				Workers: workers,
			})
			if err != nil {
				b.Fatalf("failed to create river client: %v", err)
			}

			// Insert all jobs first
			batchSize := 1000
			for i := 0; i < b.N; i += batchSize {
				count := min(batchSize, b.N-i)
				params := make([]river.InsertManyParams, count)
				for j := 0; j < count; j++ {
					params[j] = river.InsertManyParams{Args: BenchmarkJobArgs{ID: i + j}}
				}
				_, err := client.Insert(ctx, BenchmarkJobArgs{ID: i}, nil)
				if err != nil {
					// Use InsertMany for efficiency
					_, err = client.InsertMany(ctx, params)
					if err != nil {
						b.Fatalf("failed to insert jobs: %v", err)
					}
				}
			}

			// Re-insert properly with batch
			// Clear and reinsert
			pool.Exec(ctx, "DELETE FROM river_job")
			for i := 0; i < b.N; i += batchSize {
				count := min(batchSize, b.N-i)
				params := make([]river.InsertManyParams, count)
				for j := 0; j < count; j++ {
					params[j] = river.InsertManyParams{Args: BenchmarkJobArgs{ID: i + j}}
				}
				_, err := client.InsertMany(ctx, params)
				if err != nil {
					b.Fatalf("failed to insert jobs: %v", err)
				}
			}

			b.ResetTimer()

			// Start client and measure time to process all jobs
			if err := client.Start(ctx); err != nil {
				b.Fatalf("failed to start client: %v", err)
			}

			select {
			case <-worker.done:
			case <-time.After(5 * time.Minute):
				b.Fatal("timeout waiting for jobs to complete")
			}

			b.StopTimer()
			client.Stop(ctx)

			b.ReportMetric(float64(b.N)/b.Elapsed().Seconds(), "jobs/sec")
		})
	}
}

// BenchmarkRiverConcurrentInsert benchmarks concurrent job insertion
func BenchmarkRiverConcurrentInsert(b *testing.B) {
	for _, goroutines := range []int{1, 5, 10, 20} {
		b.Run(fmt.Sprintf("goroutines=%d", goroutines), func(b *testing.B) {
			ctx := context.Background()

			container, pool, err := setupPostgres(ctx)
			if err != nil {
				b.Fatalf("failed to setup postgres: %v", err)
			}
			defer container.Terminate(ctx)
			defer pool.Close()

			workers := river.NewWorkers()
			river.AddWorker(workers, &BenchmarkWorker{done: make(chan struct{}), target: int64(b.N)})

			client, err := river.NewClient(riverpgxv5.New(pool), &river.Config{
				Queues: map[string]river.QueueConfig{
					river.QueueDefault: {MaxWorkers: 0},
				},
				Workers: workers,
			})
			if err != nil {
				b.Fatalf("failed to create river client: %v", err)
			}

			if err := client.Start(ctx); err != nil {
				b.Fatalf("failed to start client: %v", err)
			}
			defer client.Stop(ctx)

			b.ResetTimer()

			var wg sync.WaitGroup
			jobsPerGoroutine := b.N / goroutines
			remainder := b.N % goroutines

			for g := 0; g < goroutines; g++ {
				jobs := jobsPerGoroutine
				if g < remainder {
					jobs++
				}
				wg.Add(1)
				go func(start, count int) {
					defer wg.Done()
					for i := 0; i < count; i++ {
						_, err := client.Insert(ctx, BenchmarkJobArgs{ID: start + i}, nil)
						if err != nil {
							b.Errorf("failed to insert job: %v", err)
							return
						}
					}
				}(g*jobsPerGoroutine, jobs)
			}
			wg.Wait()

			b.StopTimer()
			b.ReportMetric(float64(b.N)/b.Elapsed().Seconds(), "jobs/sec")
		})
	}
}

package main

import (
	"context"
	"fmt"
	"log"
	"os"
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

// Shared test infrastructure
var (
	testPool      *pgxpool.Pool
	testContainer *postgres.PostgresContainer
)

func TestMain(m *testing.M) {
	ctx := context.Background()

	var err error
	testContainer, testPool, err = setupPostgres(ctx)
	if err != nil {
		log.Fatalf("failed to setup postgres: %v", err)
	}

	code := m.Run()

	testPool.Close()
	testContainer.Terminate(ctx)

	os.Exit(code)
}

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

// cleanupJobs removes all jobs between benchmark runs
func cleanupJobs(ctx context.Context) error {
	_, err := testPool.Exec(ctx, "TRUNCATE river_job, river_leader")
	return err
}

// BenchmarkRiverInsert benchmarks job insertion throughput
func BenchmarkRiverInsert(b *testing.B) {
	ctx := context.Background()

	if err := cleanupJobs(ctx); err != nil {
		b.Fatalf("failed to cleanup: %v", err)
	}

	workers := river.NewWorkers()
	river.AddWorker(workers, &BenchmarkWorker{done: make(chan struct{}), target: int64(b.N)})

	client, err := river.NewClient(riverpgxv5.New(testPool), &river.Config{
		Queues: map[string]river.QueueConfig{
			river.QueueDefault: {MaxWorkers: 1}, // Minimal workers, focus on insert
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

	if err := cleanupJobs(ctx); err != nil {
		b.Fatalf("failed to cleanup: %v", err)
	}

	workers := river.NewWorkers()
	river.AddWorker(workers, &BenchmarkWorker{done: make(chan struct{}), target: int64(b.N)})

	client, err := river.NewClient(riverpgxv5.New(testPool), &river.Config{
		Queues: map[string]river.QueueConfig{
			river.QueueDefault: {MaxWorkers: 1}, // Minimal workers, focus on insert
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

			if err := cleanupJobs(ctx); err != nil {
				b.Fatalf("failed to cleanup: %v", err)
			}

			worker := &BenchmarkWorker{
				done:   make(chan struct{}),
				target: int64(b.N),
			}

			workers := river.NewWorkers()
			river.AddWorker(workers, worker)

			client, err := river.NewClient(riverpgxv5.New(testPool), &river.Config{
				Queues: map[string]river.QueueConfig{
					river.QueueDefault: {MaxWorkers: workerCount},
				},
				Workers:       workers,
				FetchCooldown: 1 * time.Millisecond,
			})
			if err != nil {
				b.Fatalf("failed to create river client: %v", err)
			}

			// Start client first so NOTIFY works
			if err := client.Start(ctx); err != nil {
				b.Fatalf("failed to start client: %v", err)
			}
			defer client.Stop(ctx)

			b.ResetTimer()

			// Insert all jobs while client is listening
			batchSize := 1000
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

			// Wait for all jobs to be processed
			select {
			case <-worker.done:
			case <-time.After(5 * time.Minute):
				b.Fatal("timeout waiting for jobs to complete")
			}

			b.StopTimer()

			b.ReportMetric(float64(b.N)/b.Elapsed().Seconds(), "jobs/sec")
		})
	}
}

// BenchmarkRiverSteadyState benchmarks steady-state throughput with matched load
// Sends exactly workerCount jobs, waits for completion, repeats
func BenchmarkRiverSteadyState(b *testing.B) {
	for _, workerCount := range []int{10, 50, 100} {
		b.Run(fmt.Sprintf("workers=%d", workerCount), func(b *testing.B) {
			ctx := context.Background()

			if err := cleanupJobs(ctx); err != nil {
				b.Fatalf("failed to cleanup: %v", err)
			}

			var processed atomic.Int64

			worker := &CountingWorker{processed: &processed}
			workers := river.NewWorkers()
			river.AddWorker(workers, worker)

			client, err := river.NewClient(riverpgxv5.New(testPool), &river.Config{
				Queues: map[string]river.QueueConfig{
					river.QueueDefault: {MaxWorkers: workerCount},
				},
				Workers:           workers,
				FetchCooldown: 1 * time.Millisecond,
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
				targetCount := int64((i + 1) * workerCount)

				// Insert exactly workerCount jobs
				params := make([]river.InsertManyParams, workerCount)
				for j := 0; j < workerCount; j++ {
					params[j] = river.InsertManyParams{Args: BenchmarkJobArgs{ID: i*workerCount + j}}
				}

				_, err := client.InsertMany(ctx, params)
				if err != nil {
					b.Fatalf("failed to insert batch: %v", err)
				}

				// Wait for this batch to complete
				deadline := time.Now().Add(30 * time.Second)
				for processed.Load() < targetCount {
					if time.Now().After(deadline) {
						b.Fatalf("timeout waiting for batch %d (processed=%d, target=%d)", i, processed.Load(), targetCount)
					}
					time.Sleep(100 * time.Microsecond)
				}
			}

			b.StopTimer()
			b.ReportMetric(float64(b.N*workerCount)/b.Elapsed().Seconds(), "jobs/sec")
		})
	}
}

// CountingWorker just increments a counter
type CountingWorker struct {
	river.WorkerDefaults[BenchmarkJobArgs]
	processed *atomic.Int64
}

func (w *CountingWorker) Work(ctx context.Context, job *river.Job[BenchmarkJobArgs]) error {
	w.processed.Add(1)
	return nil
}

// BenchmarkRiverConcurrentInsert benchmarks concurrent job insertion
func BenchmarkRiverConcurrentInsert(b *testing.B) {
	for _, goroutines := range []int{1, 5, 10, 20} {
		b.Run(fmt.Sprintf("goroutines=%d", goroutines), func(b *testing.B) {
			ctx := context.Background()

			if err := cleanupJobs(ctx); err != nil {
				b.Fatalf("failed to cleanup: %v", err)
			}

			workers := river.NewWorkers()
			river.AddWorker(workers, &BenchmarkWorker{done: make(chan struct{}), target: int64(b.N)})

			client, err := river.NewClient(riverpgxv5.New(testPool), &river.Config{
				Queues: map[string]river.QueueConfig{
					river.QueueDefault: {MaxWorkers: 1}, // Minimal workers, focus on insert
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

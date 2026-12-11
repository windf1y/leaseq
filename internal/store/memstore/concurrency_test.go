package memstore_test

import (
	"context"
	"errors"
	"fmt"
	"runtime"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/windf1y/leaseq/internal/store"
	"github.com/windf1y/leaseq/internal/store/memstore"
)

// TestConcurrentClaimExactlyOnce 验证：多 worker 抢单不会重复领到同一条任务，也不会丢单。
func TestConcurrentClaimExactlyOnce(t *testing.T) {
	if testing.Short() {
		t.Skip("并发压测在 -short 下跳过")
	}
	ctx := context.Background()
	s := memstore.New()
	const (
		totalJobs = 3000
		workers   = 32
	)
	mustQueue(t, s, store.QueueConfig{Name: "q", MaxRunning: 64, Capacity: totalJobs + 10, LeaseMS: 30_000})
	for i := 0; i < totalJobs; i++ {
		mustEnqueue(t, s, store.EnqueueRequest{
			QueueName: "q",
			DedupeKey: fmt.Sprintf("job-%d", i),
			Payload:   []byte(`{"i":1}`),
		})
	}

	var (
		mu       sync.Mutex
		seen     = make(map[int64]int, totalJobs)
		failures []error
		claimed  atomic.Int64
		done     atomic.Bool
		wg       sync.WaitGroup
	)
	record := func(err error) {
		mu.Lock()
		failures = append(failures, err)
		mu.Unlock()
	}

	for w := 0; w < workers; w++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for !done.Load() {
				job, err := s.Claim(ctx, "q")
				if err != nil {
					record(fmt.Errorf("claim: %w", err))
					return
				}
				if job == nil {
					runtime.Gosched()
					continue
				}
				mu.Lock()
				seen[job.ID]++
				mu.Unlock()
				claimed.Add(1)
				if err := s.Complete(ctx, job.ID, job.LeaseToken); err != nil {
					record(fmt.Errorf("complete #%d: %w", job.ID, err))
				}
			}
		}()
	}

	deadline := time.Now().Add(60 * time.Second)
	for claimed.Load() < totalJobs {
		if time.Now().After(deadline) {
			t.Fatalf("timeout: only %d/%d jobs claimed", claimed.Load(), totalJobs)
		}
		time.Sleep(time.Millisecond)
	}
	done.Store(true)
	wg.Wait()

	if len(failures) > 0 {
		t.Fatalf("%d worker errors, first: %v", len(failures), failures[0])
	}
	if len(seen) != totalJobs {
		t.Fatalf("lost or duplicated jobs: distinct=%d want=%d", len(seen), totalJobs)
	}
	for id, n := range seen {
		if n != 1 {
			t.Fatalf("job #%d claimed %d times", id, n)
		}
	}
	page, err := s.ListJobs(ctx, store.JobFilter{QueueName: "q", Status: store.StatusSucceeded, Limit: 1})
	if err != nil || page.Total != totalJobs {
		t.Fatalf("succeeded=%d want=%d err=%v", page.Total, totalJobs, err)
	}
}

// TestConcurrentMutexExclusivity 验证：并发领取时同一互斥键全局最多只有一条任务在执行。
func TestConcurrentMutexExclusivity(t *testing.T) {
	ctx := context.Background()
	s := memstore.New()
	queues := []string{"q0", "q1", "q2", "q3"}
	for _, q := range queues {
		mustQueue(t, s, store.QueueConfig{Name: q, MaxRunning: 4, Capacity: 200, LeaseMS: 30_000})
	}
	const keys = 12
	const workers = 24
	totalJobs := 0
	for _, q := range queues {
		for k := 0; k < keys; k++ {
			for n := 0; n < 4; n++ {
				mustEnqueue(t, s, store.EnqueueRequest{
					QueueName: q,
					DedupeKey: fmt.Sprintf("%s-k%d-%d", q, k, n),
					MutexKeys: []string{fmt.Sprintf("site:%d", k)},
				})
				totalJobs++
			}
		}
	}

	var (
		mu       sync.Mutex
		held     []*store.Job
		failures []error
		settled  atomic.Int64
		hold     = make(chan struct{})
		wg       sync.WaitGroup
	)
	record := func(err error) {
		mu.Lock()
		failures = append(failures, err)
		mu.Unlock()
	}

	for w := 0; w < workers; w++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for {
				gotAny := false
				for _, q := range queues {
					job, err := s.Claim(ctx, q)
					if err != nil {
						record(err)
						break
					}
					if job == nil {
						continue
					}
					gotAny = true
					mu.Lock()
					held = append(held, job)
					mu.Unlock()
				}
				if !gotAny {
					break
				}
			}
			settled.Add(1)
			<-hold
		}()
	}

	// 所有 worker 都停止领取后才做快照，避免读到中间态
	deadline := time.Now().Add(30 * time.Second)
	for settled.Load() < workers {
		if time.Now().After(deadline) {
			t.Fatalf("timeout waiting workers: settled=%d", settled.Load())
		}
		time.Sleep(time.Millisecond)
	}

	page, err := s.ListJobs(ctx, store.JobFilter{Limit: store.MaxJobPageLimit})
	if err != nil {
		t.Fatalf("list jobs: %v", err)
	}
	if page.Total != totalJobs {
		t.Fatalf("job count changed: %d want %d", page.Total, totalJobs)
	}
	holders := make(map[string]int64)
	for _, j := range page.Jobs {
		if !j.Status.HoldsMutex() {
			continue
		}
		for _, key := range j.MutexKeys {
			if prev, ok := holders[key]; ok {
				t.Fatalf("mutex %q held by both #%d and #%d", key, prev, j.ID)
			}
			holders[key] = j.ID
		}
	}
	if len(holders) == 0 {
		t.Fatal("expected some mutex holders")
	}

	mu.Lock()
	claimed := append([]*store.Job(nil), held...)
	errs := append([]error(nil), failures...)
	mu.Unlock()
	if len(errs) > 0 {
		t.Fatalf("worker errors: %v", errs[0])
	}

	// 交账：先释放所有占坑任务，再顺序排干剩余任务
	for _, j := range claimed {
		if err := s.Complete(ctx, j.ID, j.LeaseToken); err != nil {
			t.Fatalf("complete #%d: %v", j.ID, err)
		}
	}
	close(hold)
	wg.Wait()

	for round := 0; round < 1000; round++ {
		drained := 0
		for _, q := range queues {
			for {
				job, err := s.Claim(ctx, q)
				if err != nil {
					t.Fatalf("drain claim: %v", err)
				}
				if job == nil {
					break
				}
				if err := s.Complete(ctx, job.ID, job.LeaseToken); err != nil {
					t.Fatalf("drain complete: %v", err)
				}
				drained++
			}
		}
		if drained == 0 {
			break
		}
	}
	if page, _ := s.ListJobs(ctx, store.JobFilter{Status: store.StatusSucceeded, Limit: 1}); page.Total != totalJobs {
		t.Fatalf("succeeded=%d want=%d", page.Total, totalJobs)
	}
}

// TestConcurrentDedupeStorm 验证：同键并发入队只会产生一条任务。
func TestConcurrentDedupeStorm(t *testing.T) {
	ctx := context.Background()
	s := memstore.New()
	mustQueue(t, s, store.QueueConfig{Name: "q", MaxRunning: 4, Capacity: 1000, LeaseMS: 30_000})

	const goroutines = 200
	ids := make([]int64, goroutines)
	var wg sync.WaitGroup
	for i := 0; i < goroutines; i++ {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			job, err := s.Enqueue(ctx, store.EnqueueRequest{QueueName: "q", DedupeKey: "news:首页"})
			if err != nil {
				t.Errorf("enqueue: %v", err)
				return
			}
			ids[i] = job.ID
		}(i)
	}
	wg.Wait()

	for i := 1; i < goroutines; i++ {
		if ids[i] != ids[0] {
			t.Fatalf("dedupe storm produced distinct ids: %d vs %d", ids[0], ids[i])
		}
	}
	if page, _ := s.ListJobs(ctx, store.JobFilter{QueueName: "q"}); page.Total != 1 {
		t.Fatalf("dedupe storm created %d jobs, want 1", page.Total)
	}
}

// TestConcurrentCapacityBackpressure 验证：并发入队时容量边界严格，不会被击穿。
func TestConcurrentCapacityBackpressure(t *testing.T) {
	ctx := context.Background()
	s := memstore.New()
	const capacity = 100
	mustQueue(t, s, store.QueueConfig{Name: "q", MaxRunning: 4, Capacity: capacity, LeaseMS: 30_000})

	const attempts = 400
	var (
		ok     atomic.Int64
		full   atomic.Int64
		others []error
		mu     sync.Mutex
		wg     sync.WaitGroup
	)
	for i := 0; i < attempts; i++ {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			_, err := s.Enqueue(ctx, store.EnqueueRequest{QueueName: "q", DedupeKey: fmt.Sprintf("k-%d", i)})
			switch {
			case err == nil:
				ok.Add(1)
			case errors.Is(err, store.ErrQueueFull):
				full.Add(1)
			default:
				mu.Lock()
				others = append(others, err)
				mu.Unlock()
			}
		}(i)
	}
	wg.Wait()

	if len(others) > 0 {
		t.Fatalf("unexpected errors: %v", others[0])
	}
	if ok.Load() != capacity {
		t.Fatalf("accepted=%d want=%d", ok.Load(), capacity)
	}
	if full.Load() != attempts-capacity {
		t.Fatalf("rejected=%d want=%d", full.Load(), attempts-capacity)
	}
	if page, _ := s.ListJobs(ctx, store.JobFilter{QueueName: "q"}); page.Total != capacity {
		t.Fatalf("stored jobs=%d want=%d", page.Total, capacity)
	}
}

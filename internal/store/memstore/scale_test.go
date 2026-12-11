package memstore_test

import (
	"context"
	"fmt"
	"runtime"
	"strconv"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/windf1y/leaseq/internal/store"
	"github.com/windf1y/leaseq/internal/store/memstore"
)

// TestScaleEnqueueManyJobs 验证十万级任务入队的内存与耗时，并确保列表查询是分页而不是全量复制。
func TestScaleEnqueueManyJobs(t *testing.T) {
	if testing.Short() {
		t.Skip("规模测试在 -short 下跳过")
	}
	ctx := context.Background()
	const total = 100_000
	s := memstore.New()
	mustQueue(t, s, store.QueueConfig{Name: "bulk", MaxRunning: 32, Capacity: total, LeaseMS: 60_000})
	payload := []byte(`{"url":"https://example.com/news/0000000000","depth":3}`)

	runtime.GC()
	var before, after runtime.MemStats
	runtime.ReadMemStats(&before)

	start := time.Now()
	for i := 0; i < total; i++ {
		mustEnqueue(t, s, store.EnqueueRequest{
			QueueName: "bulk",
			DedupeKey: fmt.Sprintf("job-%06d", i),
			Payload:   payload,
		})
	}
	enqueueCost := time.Since(start)

	runtime.GC()
	runtime.ReadMemStats(&after)
	heapDelta := int64(after.HeapAlloc) - int64(before.HeapAlloc)
	perJob := float64(heapDelta) / total
	t.Logf("入队 %d 条耗时 %s (%.2f 万条/秒), 堆增量 %.1f MiB (%.0f B/条)",
		total, enqueueCost.Round(time.Millisecond), float64(total)/enqueueCost.Seconds()/1e4,
		float64(heapDelta)/(1<<20), perJob)
	if heapDelta > 300<<20 {
		t.Fatalf("100k 任务占用 %d MiB，疑似内存泄漏", heapDelta>>20)
	}

	page, err := s.ListJobs(ctx, store.JobFilter{QueueName: "bulk", Limit: 1})
	if err != nil || page.Total != total {
		t.Fatalf("total=%d want=%d err=%v", page.Total, total, err)
	}

	// 分页查询只返回一页，耗时应远小于入队总耗时
	start = time.Now()
	page, err = s.ListJobs(ctx, store.JobFilter{Limit: 100})
	if err != nil || len(page.Jobs) != 100 {
		t.Fatalf("page size=%d err=%v", len(page.Jobs), err)
	}
	t.Logf("按 limit=100 查询 %d 条任务的首页耗时 %s", total, time.Since(start).Round(time.Millisecond))
}

// TestScaleDrainAcrossQueues 模拟 16 条队列、64 个 worker 并发排干 2.4 万条任务，校验不丢单、不重单。
func TestScaleDrainAcrossQueues(t *testing.T) {
	if testing.Short() {
		t.Skip("规模测试在 -short 下跳过")
	}
	ctx := context.Background()
	s := memstore.New()
	const (
		queueCount   = 16
		perQueue     = 1500
		workers      = 64
		totalJobs    = queueCount * perQueue
		oneQueueSize = perQueue
	)
	queues := make([]string, queueCount)
	for i := range queues {
		queues[i] = fmt.Sprintf("q-%02d", i)
		mustQueue(t, s, store.QueueConfig{Name: queues[i], MaxRunning: 16, Capacity: oneQueueSize, LeaseMS: 60_000})
	}
	for _, q := range queues {
		for i := 0; i < perQueue; i++ {
			mustEnqueue(t, s, store.EnqueueRequest{
				QueueName: q,
				DedupeKey: fmt.Sprintf("%s-%d", q, i),
				MutexKeys: []string{fmt.Sprintf("%s:site-%d", q, i%17)},
				Payload:   []byte(`{"ok":true}`),
			})
		}
	}

	var (
		mu        sync.Mutex
		seen      = make(map[int64]int, totalJobs)
		failures  []error
		completed atomic.Int64
		done      = make(chan struct{})
		wg        sync.WaitGroup
	)
	record := func(err error) {
		mu.Lock()
		failures = append(failures, err)
		mu.Unlock()
	}

	start := time.Now()
	for w := 0; w < workers; w++ {
		wg.Add(1)
		go func(w int) {
			defer wg.Done()
			for {
				select {
				case <-done:
					return
				default:
				}
				q := queues[(w+int(completed.Load()))%queueCount]
				job, err := s.Claim(ctx, q)
				if err != nil {
					record(err)
					continue
				}
				if job == nil {
					runtime.Gosched()
					continue
				}
				mu.Lock()
				seen[job.ID]++
				mu.Unlock()
				if err := s.Complete(ctx, job.ID, job.LeaseToken); err != nil {
					record(err)
				}
				completed.Add(1)
			}
		}(w)
	}

	deadline := time.Now().Add(120 * time.Second)
	for completed.Load() < totalJobs {
		if time.Now().After(deadline) {
			t.Fatalf("timeout: completed=%d/%d", completed.Load(), totalJobs)
		}
		time.Sleep(2 * time.Millisecond)
	}
	close(done)
	wg.Wait()
	elapsed := time.Since(start)

	if len(failures) > 0 {
		t.Fatalf("%d errors, first: %v", len(failures), failures[0])
	}
	if len(seen) != totalJobs {
		t.Fatalf("distinct jobs=%d want=%d", len(seen), totalJobs)
	}
	for id, n := range seen {
		if n != 1 {
			t.Fatalf("job #%d completed %d times", id, n)
		}
	}
	page, err := s.ListJobs(ctx, store.JobFilter{Status: store.StatusSucceeded, Limit: 1})
	if err != nil || page.Total != totalJobs {
		t.Fatalf("succeeded=%d want=%d err=%v", page.Total, totalJobs, err)
	}
	t.Logf("并发排干 %d 条任务耗时 %s (%.0f 条/秒)", totalJobs, elapsed.Round(time.Millisecond),
		float64(totalJobs)/elapsed.Seconds())
}

func BenchmarkEnqueue(b *testing.B) {
	ctx := context.Background()
	s := memstore.New()
	_ = s.UpsertQueue(ctx, store.QueueConfig{Name: "q", MaxRunning: 8, Capacity: b.N + 1, LeaseMS: 60_000})
	payload := []byte(`{"url":"https://example.com/a"}`)
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		if _, err := s.Enqueue(ctx, store.EnqueueRequest{QueueName: "q", DedupeKey: strconv.Itoa(i), Payload: payload}); err != nil {
			b.Fatal(err)
		}
	}
}

func BenchmarkClaimAtDepth(b *testing.B) {
	for _, depth := range []int{1_000, 10_000, 50_000} {
		b.Run(fmt.Sprintf("depth=%d", depth), func(b *testing.B) {
			ctx := context.Background()
			s := memstore.New()
			_ = s.UpsertQueue(ctx, store.QueueConfig{Name: "q", MaxRunning: 8, Capacity: depth + 10, LeaseMS: 60_000})
			for i := 0; i < depth; i++ {
				if _, err := s.Enqueue(ctx, store.EnqueueRequest{QueueName: "q", DedupeKey: "seed-" + strconv.Itoa(i), Payload: []byte(`{}`)}); err != nil {
					b.Fatal(err)
				}
			}
			b.ReportAllocs()
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				job, err := s.Claim(ctx, "q")
				if err != nil || job == nil {
					b.Fatalf("claim %d: %v", i, err)
				}
				if err := s.Complete(ctx, job.ID, job.LeaseToken); err != nil {
					b.Fatalf("complete %d: %v", i, err)
				}
				// 回填一条，保持队列深度稳定（入队成本约 2µs，远小于一次领取）
				if _, err := s.Enqueue(ctx, store.EnqueueRequest{QueueName: "q", DedupeKey: "refill-" + strconv.Itoa(i), Payload: []byte(`{}`)}); err != nil {
					b.Fatal(err)
				}
			}
		})
	}
}

func BenchmarkListJobsFirstPage(b *testing.B) {
	ctx := context.Background()
	s := memstore.New()
	_ = s.UpsertQueue(ctx, store.QueueConfig{Name: "q", MaxRunning: 8, Capacity: 20_001, LeaseMS: 60_000})
	for i := 0; i < 20_000; i++ {
		if _, err := s.Enqueue(ctx, store.EnqueueRequest{QueueName: "q", DedupeKey: strconv.Itoa(i), Payload: []byte(`{}`)}); err != nil {
			b.Fatal(err)
		}
	}
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		if _, err := s.ListJobs(ctx, store.JobFilter{QueueName: "q", Limit: 100}); err != nil {
			b.Fatal(err)
		}
	}
}

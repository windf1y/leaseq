package memstore

import (
	"context"
	"fmt"
	"math/rand"
	"sync"
	"testing"
	"time"

	"github.com/windf1y/leaseq/internal/store"
)

// checkInvariants 校验 jobs、队列索引、计数、互斥索引、幂等索引、租约字段六者自洽。
// 调用方必须持有 m.mu。
func checkInvariants(t *testing.T, m *MemoryStore) {
	t.Helper()

	for name, q := range m.queues {
		want := map[store.JobStatus]int{}
		pending, running := 0, 0
		for _, j := range m.jobs {
			if j.QueueName != name {
				continue
			}
			want[j.Status]++
			if j.Status.IsPending() {
				pending++
			} else if j.Status == store.StatusRunning {
				running++
			}
		}
		if pending != len(q.pending) {
			t.Errorf("queue %q: pending index=%d, jobs=%d", name, len(q.pending), pending)
			return
		}
		if running != len(q.running) {
			t.Errorf("queue %q: running index=%d, jobs=%d", name, len(q.running), running)
			return
		}
		if got := want[store.StatusQueued] + want[store.StatusRetryWait] + want[store.StatusWaitingTransfer]; got != len(q.pending) {
			t.Errorf("queue %q: status counters sum=%d, pending=%d", name, got, len(q.pending))
			return
		}
		for _, s := range []store.JobStatus{store.StatusQueued, store.StatusRunning, store.StatusRetryWait,
			store.StatusWaitingTransfer, store.StatusSucceeded, store.StatusDead} {
			if q.counts[s] != want[s] {
				t.Errorf("queue %q: count[%s]=%d, jobs=%d", name, s, q.counts[s], want[s])
				return
			}
		}
	}

	for _, j := range m.jobs {
		q := m.queues[j.QueueName]
		if q == nil {
			t.Errorf("job #%d references missing queue %q", j.ID, j.QueueName)
			return
		}
		_, inPending := q.pending[j.ID]
		_, inRunning := q.running[j.ID]
		switch {
		case j.Status.IsPending() && !inPending:
			t.Errorf("job #%d status=%s but missing from pending index", j.ID, j.Status)
			return
		case j.Status == store.StatusRunning && !inRunning:
			t.Errorf("job #%d status=running but missing from running index", j.ID)
			return
		case !j.Status.IsActive() && (inPending || inRunning):
			t.Errorf("job #%d status=%s but still in queue index", j.ID, j.Status)
			return
		}
		if j.Status == store.StatusRunning {
			if j.LeaseToken == "" || j.LeaseUntil.IsZero() {
				t.Errorf("job #%d running without lease", j.ID)
				return
			}
		} else if j.LeaseToken != "" || !j.LeaseUntil.IsZero() {
			t.Errorf("job #%d status=%s still carries lease", j.ID, j.Status)
			return
		}
	}

	wantLocks := map[string]map[int64]struct{}{}
	for _, j := range m.jobs {
		if !j.Status.HoldsMutex() {
			continue
		}
		for _, key := range j.MutexKeys {
			if wantLocks[key] == nil {
				wantLocks[key] = map[int64]struct{}{}
			}
			wantLocks[key][j.ID] = struct{}{}
		}
	}
	if len(wantLocks) != len(m.locks) {
		t.Errorf("mutex index has %d keys, jobs hold %d", len(m.locks), len(wantLocks))
		return
	}
	for key, ids := range wantLocks {
		got := m.locks[key]
		if len(got) != len(ids) {
			t.Errorf("mutex %q holders=%d, jobs hold=%d", key, len(got), len(ids))
			return
		}
		for id := range ids {
			if _, ok := got[id]; !ok {
				t.Errorf("mutex %q missing holder #%d", key, id)
				return
			}
		}
	}

	for name, keys := range m.dedupe {
		for key, id := range keys {
			j := m.jobs[id]
			if j == nil || !j.Status.IsActive() || j.QueueName != name || j.DedupeKey != key {
				t.Errorf("stale dedupe entry %s/%s -> #%d", name, key, id)
				return
			}
		}
	}
	for _, j := range m.jobs {
		if !j.Status.IsActive() || j.DedupeKey == "" {
			continue
		}
		if keys := m.dedupe[j.QueueName]; keys == nil || keys[j.DedupeKey] != j.ID {
			t.Errorf("active job #%d missing dedupe entry %q", j.ID, j.DedupeKey)
			return
		}
	}
}

type manualClock struct{ at time.Time }

func (c *manualClock) Now() time.Time { return c.at }

// TestRandomizedInvariants 用随机操作序列反复冲击状态机，每一步都校验内部索引自洽。
func TestRandomizedInvariants(t *testing.T) {
	clk := &manualClock{at: time.Unix(1_700_000_000, 0)}
	m := New(WithClock(clk.Now))
	ctx := context.Background()
	if err := m.UpsertQueue(ctx, store.QueueConfig{Name: "a", MaxRunning: 3, Capacity: 30, LeaseMS: 1000, ReserveSlots: 1}); err != nil {
		t.Fatal(err)
	}
	if err := m.UpsertQueue(ctx, store.QueueConfig{Name: "b", MaxRunning: 2, Capacity: 30, LeaseMS: 2000}); err != nil {
		t.Fatal(err)
	}

	rng := rand.New(rand.NewSource(20240401))
	queues := []string{"a", "b"}
	keys := []string{"site:x", "site:y", "group:g"}
	priorities := []int{-1, 0, 5}
	leased := map[int64]string{}
	pick := func() (int64, string, bool) {
		if len(leased) == 0 {
			return 0, "", false
		}
		ids := make([]int64, 0, len(leased))
		for id := range leased {
			ids = append(ids, id)
		}
		id := ids[rng.Intn(len(ids))]
		return id, leased[id], true
	}

	for i := 0; i < 1200; i++ {
		switch rng.Intn(12) {
		case 0, 1, 2:
			var mutex []string
			for _, k := range keys {
				if rng.Intn(3) == 0 {
					mutex = append(mutex, k)
				}
			}
			_, _ = m.Enqueue(ctx, store.EnqueueRequest{
				QueueName:   queues[rng.Intn(len(queues))],
				DedupeKey:   fmt.Sprintf("d-%d", rng.Intn(40)),
				MutexKeys:   mutex,
				Priority:    priorities[rng.Intn(len(priorities))],
				MaxAttempts: 2 + rng.Intn(2),
			})
		case 3, 4, 5:
			if j, err := m.Claim(ctx, queues[rng.Intn(len(queues))]); err == nil && j != nil {
				leased[j.ID] = j.LeaseToken
			}
		case 6:
			if id, tok, ok := pick(); ok {
				_ = m.Heartbeat(ctx, id, tok)
			}
		case 7:
			if id, tok, ok := pick(); ok {
				_ = m.Complete(ctx, id, tok)
				delete(leased, id)
			}
		case 8:
			if id, tok, ok := pick(); ok {
				_ = m.Fail(ctx, id, tok, time.Duration(rng.Intn(2000))*time.Millisecond, "boom")
				delete(leased, id)
			}
		case 9:
			if id, tok, ok := pick(); ok {
				_ = m.Defer(ctx, id, tok, time.Duration(rng.Intn(2000))*time.Millisecond, "later")
				delete(leased, id)
			}
		case 10:
			if id, tok, ok := pick(); ok {
				_ = m.Transfer(ctx, id, tok, queues[rng.Intn(len(queues))])
				delete(leased, id)
			}
		case 11:
			switch rng.Intn(4) {
			case 0:
				_, _ = m.ReapExpiredLeases(ctx)
			case 1:
				_, _ = m.PruneFinished(ctx, clk.at.Add(-2*time.Second))
			case 2:
				clk.at = clk.at.Add(time.Duration(rng.Intn(1500)) * time.Millisecond)
			case 3:
				_ = m.SetQueuePaused(ctx, queues[rng.Intn(len(queues))], rng.Intn(2) == 0)
			}
		}

		m.mu.Lock()
		checkInvariants(t, m)
		m.mu.Unlock()
		if t.Failed() {
			return
		}
	}
}

// TestInvariantsUnderConcurrentLoad 在并发读写的同时持续校验内部索引，专门抓竞态下的索引漂移。
func TestInvariantsUnderConcurrentLoad(t *testing.T) {
	if testing.Short() {
		t.Skip("并发不变量检查在 -short 下跳过")
	}
	m := New()
	ctx := context.Background()
	queues := []string{"q0", "q1", "q2", "q3"}
	for _, q := range queues {
		if err := m.UpsertQueue(ctx, store.QueueConfig{Name: q, MaxRunning: 4, Capacity: 60, LeaseMS: 150}); err != nil {
			t.Fatal(err)
		}
	}

	stop := make(chan struct{})
	var checker sync.WaitGroup
	checker.Add(1)
	go func() {
		defer checker.Done()
		for {
			select {
			case <-stop:
				return
			default:
			}
			m.mu.Lock()
			checkInvariants(t, m)
			m.mu.Unlock()
			time.Sleep(time.Millisecond)
		}
	}()

	var wg sync.WaitGroup
	for w := 0; w < 8; w++ {
		wg.Add(1)
		go func(seed int64) {
			defer wg.Done()
			rng := rand.New(rand.NewSource(seed))
			leased := map[int64]string{}
			deadline := time.Now().Add(400 * time.Millisecond)
			for time.Now().Before(deadline) {
				switch rng.Intn(8) {
				case 0:
					_, _ = m.Enqueue(ctx, store.EnqueueRequest{
						QueueName:   queues[rng.Intn(len(queues))],
						DedupeKey:   fmt.Sprintf("k-%d", rng.Intn(30)),
						MutexKeys:   []string{fmt.Sprintf("site:%d", rng.Intn(4))},
						MaxAttempts: 2,
					})
				case 1, 2:
					if j, err := m.Claim(ctx, queues[rng.Intn(len(queues))]); err == nil && j != nil {
						leased[j.ID] = j.LeaseToken
					}
				case 3:
					for id, tok := range leased {
						if rng.Intn(4) == 0 {
							_ = m.Heartbeat(ctx, id, tok)
						}
					}
				case 4:
					for id, tok := range leased {
						if rng.Intn(3) == 0 {
							_ = m.Complete(ctx, id, tok)
							delete(leased, id)
						}
					}
				case 5:
					for id, tok := range leased {
						if rng.Intn(5) == 0 {
							_ = m.Fail(ctx, id, tok, 0, "boom")
							delete(leased, id)
						}
					}
				case 6:
					_, _ = m.ReapExpiredLeases(ctx)
				case 7:
					_, _ = m.PruneFinished(ctx, time.Now().Add(-time.Second))
				}
			}
		}(int64(w))
	}
	wg.Wait()
	close(stop)
	checker.Wait()

	m.mu.Lock()
	checkInvariants(t, m)
	m.mu.Unlock()
}

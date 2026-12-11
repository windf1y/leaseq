package memstore_test

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/windf1y/leaseq/internal/store"
	"github.com/windf1y/leaseq/internal/store/memstore"
)

// fakeClock 让租约、退避、清理窗口可以确定性地推进，测试不必 sleep。
type fakeClock struct{ at time.Time }

func newFakeClock() *fakeClock {
	return &fakeClock{at: time.Unix(1_700_000_000, 0)}
}

func (c *fakeClock) Now() time.Time { return c.at }

func (c *fakeClock) Advance(d time.Duration) { c.at = c.at.Add(d) }

func TestLeaseExpiryRequeuesAndFencesOldToken(t *testing.T) {
	ctx := context.Background()
	clk := newFakeClock()
	s := memstore.New(memstore.WithClock(clk.Now))
	mustQueue(t, s, store.QueueConfig{Name: "q", MaxRunning: 2, Capacity: 10, LeaseMS: 1000})

	mustEnqueue(t, s, store.EnqueueRequest{QueueName: "q", DedupeKey: "job", MaxAttempts: 2})
	first := mustClaim(t, s, "q")

	// 续租必须真正延长有效期：原租约在 +1000ms 到期，续租后到 +1900ms
	clk.Advance(900 * time.Millisecond)
	if err := s.Heartbeat(ctx, first.ID, first.LeaseToken); err != nil {
		t.Fatalf("heartbeat: %v", err)
	}
	clk.Advance(1099 * time.Millisecond) // 现在 = 1999ms，已超过续租后的 1900ms
	if err := s.Complete(ctx, first.ID, first.LeaseToken); !errors.Is(err, store.ErrLeaseInvalid) {
		t.Fatalf("expired token must be rejected, got %v", err)
	}

	// 清道夫回收后进入 retry_wait，并重新可领
	reaped, err := s.ReapExpiredLeases(ctx)
	if err != nil || reaped != 1 {
		t.Fatalf("reap: reaped=%d err=%v", reaped, err)
	}
	page, err := s.ListJobs(ctx, store.JobFilter{QueueName: "q"})
	if err != nil || page.Total != 1 || page.Jobs[0].Status != store.StatusRetryWait {
		t.Fatalf("reaped job status: %+v err=%v", page.Jobs, err)
	}

	second := mustClaim(t, s, "q")
	if second.ID != first.ID || second.Attempts != 2 || second.LeaseToken == first.LeaseToken {
		t.Fatalf("reclaim should issue a new token: %+v", second)
	}
	if err := s.Complete(ctx, second.ID, second.LeaseToken); err != nil {
		t.Fatalf("complete with fresh token: %v", err)
	}
	if st := queueStats(t, s, "q"); st.Succeeded != 1 {
		t.Fatalf("want 1 succeeded, got %+v", st)
	}
}

func TestLeaseExpiryExhaustedGoesDeadAndReleasesMutex(t *testing.T) {
	ctx := context.Background()
	clk := newFakeClock()
	s := memstore.New(memstore.WithClock(clk.Now))
	mustQueue(t, s, store.QueueConfig{Name: "q", MaxRunning: 2, Capacity: 10, LeaseMS: 1000})

	mustEnqueue(t, s, store.EnqueueRequest{QueueName: "q", DedupeKey: "dead", MutexKeys: []string{"site:a"}, MaxAttempts: 1})
	other := mustEnqueue(t, s, store.EnqueueRequest{QueueName: "q", DedupeKey: "other", MutexKeys: []string{"site:a"}})
	j := mustClaim(t, s, "q")

	clk.Advance(1500 * time.Millisecond)
	if reaped, _ := s.ReapExpiredLeases(ctx); reaped != 1 {
		t.Fatalf("want 1 reaped, got %d", reaped)
	}
	st := queueStats(t, s, "q")
	if st.Dead != 1 || st.Running != 0 {
		t.Fatalf("expired job should be dead: %+v", st)
	}
	if err := s.Complete(ctx, j.ID, j.LeaseToken); !errors.Is(err, store.ErrLeaseInvalid) {
		t.Fatalf("dead job token must be rejected, got %v", err)
	}
	// 死信必须释放互斥键，否则同站任务被永久阻塞
	if got := mustClaim(t, s, "q"); got.ID != other.ID {
		t.Fatalf("mutex not released after dead, got job %d", got.ID)
	}
}

func TestBackoffHonoursClock(t *testing.T) {
	ctx := context.Background()
	clk := newFakeClock()
	s := memstore.New(memstore.WithClock(clk.Now))
	mustQueue(t, s, store.QueueConfig{Name: "q", MaxRunning: 2, Capacity: 10, LeaseMS: 5000})

	mustEnqueue(t, s, store.EnqueueRequest{QueueName: "q", DedupeKey: "job", MaxAttempts: 3})
	j := mustClaim(t, s, "q")
	if err := s.Fail(ctx, j.ID, j.LeaseToken, 5*time.Second, "downstream 429"); err != nil {
		t.Fatalf("fail: %v", err)
	}
	if got := mustClaimOrNil(t, s, "q"); got != nil {
		t.Fatalf("job must wait for backoff, got %d", got.ID)
	}
	clk.Advance(4999 * time.Millisecond)
	if got := mustClaimOrNil(t, s, "q"); got != nil {
		t.Fatalf("job claimed 1ms too early")
	}
	clk.Advance(2 * time.Millisecond)
	if got := mustClaim(t, s, "q"); got.ID != j.ID || got.Attempts != 2 {
		t.Fatalf("retry after backoff unexpected: %+v", got)
	}
}

func TestDeferRefundsAttempt(t *testing.T) {
	ctx := context.Background()
	clk := newFakeClock()
	s := memstore.New(memstore.WithClock(clk.Now))
	mustQueue(t, s, store.QueueConfig{Name: "q", MaxRunning: 2, Capacity: 10, LeaseMS: 5000})

	mustEnqueue(t, s, store.EnqueueRequest{QueueName: "q", DedupeKey: "job", MaxAttempts: 1})
	j := mustClaim(t, s, "q")
	if err := s.Defer(ctx, j.ID, j.LeaseToken, 2*time.Second, "worker draining"); err != nil {
		t.Fatalf("defer: %v", err)
	}
	page, _ := s.ListJobs(ctx, store.JobFilter{QueueName: "q"})
	if page.Jobs[0].Attempts != 0 || page.Jobs[0].Status != store.StatusRetryWait || page.Jobs[0].LastError != "worker draining" {
		t.Fatalf("defer should refund attempt: %+v", page.Jobs[0])
	}
	if got := mustClaimOrNil(t, s, "q"); got != nil {
		t.Fatalf("deferred job claimable too early")
	}
	clk.Advance(2 * time.Second)
	if got := mustClaim(t, s, "q"); got.ID != j.ID || got.Attempts != 1 {
		t.Fatalf("deferred job not reclaimable: %+v", got)
	}
}

func TestHeartbeatAfterExpiryRejected(t *testing.T) {
	ctx := context.Background()
	clk := newFakeClock()
	s := memstore.New(memstore.WithClock(clk.Now))
	mustQueue(t, s, store.QueueConfig{Name: "q", MaxRunning: 2, Capacity: 10, LeaseMS: 1000})

	mustEnqueue(t, s, store.EnqueueRequest{QueueName: "q", DedupeKey: "job"})
	j := mustClaim(t, s, "q")
	clk.Advance(1001 * time.Millisecond)
	if err := s.Heartbeat(ctx, j.ID, j.LeaseToken); !errors.Is(err, store.ErrLeaseInvalid) {
		t.Fatalf("heartbeat on expired lease: want ErrLeaseInvalid, got %v", err)
	}
}

func TestPruneFinishedRespectsRetentionWindow(t *testing.T) {
	ctx := context.Background()
	clk := newFakeClock()
	s := memstore.New(memstore.WithClock(clk.Now))
	mustQueue(t, s, store.QueueConfig{Name: "q", MaxRunning: 2, Capacity: 10, LeaseMS: 5000})

	mustEnqueue(t, s, store.EnqueueRequest{QueueName: "q", DedupeKey: "done"})
	j := mustClaim(t, s, "q")
	if err := s.Complete(ctx, j.ID, j.LeaseToken); err != nil {
		t.Fatalf("complete: %v", err)
	}

	clk.Advance(5 * time.Minute)
	if pruned, _ := s.PruneFinished(ctx, clk.Now().Add(-10*time.Minute)); pruned != 0 {
		t.Fatalf("finished job inside window should be kept, pruned=%d", pruned)
	}
	clk.Advance(6 * time.Minute)
	if pruned, _ := s.PruneFinished(ctx, clk.Now().Add(-10*time.Minute)); pruned != 1 {
		t.Fatalf("finished job outside window should be pruned, pruned=%d", pruned)
	}
	if st := queueStats(t, s, "q"); st.Succeeded != 0 {
		t.Fatalf("counter not decremented after prune: %+v", st)
	}
	// 清理后幂等索引同样释放
	again := mustEnqueue(t, s, store.EnqueueRequest{QueueName: "q", DedupeKey: "done"})
	if again.ID == j.ID {
		t.Fatalf("pruned job still owns dedupe key")
	}
}

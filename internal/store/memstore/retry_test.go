package memstore_test

import (
	"context"
	"errors"
	"testing"

	"github.com/windf1y/leaseq/internal/store"
	"github.com/windf1y/leaseq/internal/store/memstore"
)

func TestRetryDeadJob(t *testing.T) {
	ctx := context.Background()
	s := memstore.New()
	mustQueue(t, s, store.QueueConfig{Name: "q", MaxRunning: 2, Capacity: 5, LeaseMS: 60000})

	// 一条尝试次数用尽的死信
	dead := mustEnqueue(t, s, store.EnqueueRequest{QueueName: "q", DedupeKey: "k", MaxAttempts: 1})
	claimed := mustClaim(t, s, "q")
	if err := s.Fail(ctx, claimed.ID, claimed.LeaseToken, 0, "permanent"); err != nil {
		t.Fatalf("fail: %v", err)
	}
	if j := mustClaimOrNil(t, s, "q"); j != nil {
		t.Fatalf("dead job should not be claimable, got %d", j.ID)
	}
	// 重试后回到排队状态，尝试次数清零
	if err := s.Retry(ctx, dead.ID); err != nil {
		t.Fatalf("retry dead: %v", err)
	}
	page, _ := s.ListJobs(ctx, store.JobFilter{QueueName: "q"})
	if page.Jobs[0].Status != store.StatusQueued || page.Jobs[0].Attempts != 0 {
		t.Fatalf("retried job: %+v", page.Jobs[0])
	}
	// 未结束的任务不能重试
	if err := s.Retry(ctx, dead.ID); !errors.Is(err, store.ErrInvalidRequest) {
		t.Fatalf("retry queued job: want ErrInvalidRequest, got %v", err)
	}
	running := mustClaim(t, s, "q")
	if err := s.Retry(ctx, running.ID); !errors.Is(err, store.ErrInvalidRequest) {
		t.Fatalf("retry running job: want ErrInvalidRequest, got %v", err)
	}
	if err := s.Retry(ctx, 999_999); !errors.Is(err, store.ErrJobNotFound) {
		t.Fatalf("retry missing job: want ErrJobNotFound, got %v", err)
	}

	// 再次耗尽进入死信，然后把等待容量填满
	if err := s.Fail(ctx, running.ID, running.LeaseToken, 0, "again"); err != nil {
		t.Fatalf("fail: %v", err)
	}
	for i := 0; i < 5; i++ {
		mustEnqueue(t, s, store.EnqueueRequest{QueueName: "q", DedupeKey: "filler-" + string(rune('a'+i))})
	}
	if err := s.Retry(ctx, running.ID); !errors.Is(err, store.ErrQueueFull) {
		t.Fatalf("retry into full queue: want ErrQueueFull, got %v", err)
	}

	// 容量释放后，同幂等键已有活跃任务 -> 拒绝重试，避免破坏去重
	if _, err := s.PurgeQueue(ctx, "q"); err != nil {
		t.Fatalf("purge: %v", err)
	}
	fresh := mustEnqueue(t, s, store.EnqueueRequest{QueueName: "q", DedupeKey: "k", MaxAttempts: 1})
	if fresh.ID == running.ID {
		t.Fatal("dead job should not own the dedupe key")
	}
	if err := s.Retry(ctx, running.ID); !errors.Is(err, store.ErrDedupeConflict) {
		t.Fatalf("retry with dedupe conflict: want ErrDedupeConflict, got %v", err)
	}
}

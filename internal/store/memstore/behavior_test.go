package memstore_test

import (
	"context"
	"errors"
	"testing"

	"github.com/windf1y/leaseq/internal/store"
	"github.com/windf1y/leaseq/internal/store/memstore"
)

func mustQueue(t *testing.T, s *memstore.MemoryStore, cfg store.QueueConfig) {
	t.Helper()
	if err := s.UpsertQueue(context.Background(), cfg); err != nil {
		t.Fatalf("upsert queue %q: %v", cfg.Name, err)
	}
}

func mustEnqueue(t *testing.T, s *memstore.MemoryStore, req store.EnqueueRequest) *store.Job {
	t.Helper()
	j, err := s.Enqueue(context.Background(), req)
	if err != nil {
		t.Fatalf("enqueue %+v: %v", req, err)
	}
	return j
}

func mustClaim(t *testing.T, s *memstore.MemoryStore, queue string) *store.Job {
	t.Helper()
	j, err := s.Claim(context.Background(), queue)
	if err != nil {
		t.Fatalf("claim %q: %v", queue, err)
	}
	if j == nil {
		t.Fatalf("claim %q: expected a job, got none", queue)
	}
	return j
}

func queueStats(t *testing.T, s *memstore.MemoryStore, name string) store.QueueStats {
	t.Helper()
	all, err := s.ListQueues(context.Background())
	if err != nil {
		t.Fatalf("list queues: %v", err)
	}
	for _, q := range all {
		if q.Config.Name == name {
			return q
		}
	}
	t.Fatalf("queue %q not found", name)
	return store.QueueStats{}
}

func TestQueueConfigCreateDefaultsAndStrictUpdate(t *testing.T) {
	ctx := context.Background()
	s := memstore.New()

	// 新建时未填字段补默认值，并去掉名字两端空白
	if err := s.UpsertQueue(ctx, store.QueueConfig{Name: "  crawl.http  "}); err != nil {
		t.Fatalf("create with defaults: %v", err)
	}
	got := queueStats(t, s, "crawl.http")
	if got.Config.MaxRunning != store.DefaultMaxRunning ||
		got.Config.Capacity != store.DefaultCapacity ||
		got.Config.LeaseMS != int(store.DefaultLease.Milliseconds()) {
		t.Fatalf("defaults not applied: %+v", got.Config)
	}
	if got.Config.Paused {
		t.Fatalf("new queue must not be paused")
	}

	// 保底槽位必须小于总并发，否则低优任务永久饥饿
	err := s.UpsertQueue(ctx, store.QueueConfig{Name: "bad", MaxRunning: 2, Capacity: 10, LeaseMS: 1000, ReserveSlots: 2})
	if !errors.Is(err, store.ErrInvalidConfig) {
		t.Fatalf("reserve_slots >= max_running: want ErrInvalidConfig, got %v", err)
	}
	err = s.UpsertQueue(ctx, store.QueueConfig{Name: "bad", MaxRunning: 2, Capacity: 10, LeaseMS: 10})
	if !errors.Is(err, store.ErrInvalidConfig) {
		t.Fatalf("lease too small: want ErrInvalidConfig, got %v", err)
	}

	// 更新必须显式给全，避免零值把线上配置冲掉
	err = s.UpsertQueue(ctx, store.QueueConfig{Name: "crawl.http", MaxRunning: 8})
	if !errors.Is(err, store.ErrInvalidConfig) {
		t.Fatalf("partial update: want ErrInvalidConfig, got %v", err)
	}

	// 更新不会顺手把暂停状态改掉
	if err := s.SetQueuePaused(ctx, "crawl.http", true); err != nil {
		t.Fatalf("pause: %v", err)
	}
	if err := s.UpsertQueue(ctx, store.QueueConfig{Name: "crawl.http", MaxRunning: 8, Capacity: 50, LeaseMS: 2000, ReserveSlots: 2}); err != nil {
		t.Fatalf("update: %v", err)
	}
	got = queueStats(t, s, "crawl.http")
	if !got.Config.Paused || got.Config.MaxRunning != 8 || got.Config.ReserveSlots != 2 {
		t.Fatalf("update result unexpected: %+v", got.Config)
	}
}

func TestEnqueueRequestNormalize(t *testing.T) {
	ctx := context.Background()
	s := memstore.New()
	mustQueue(t, s, store.QueueConfig{Name: "q"})

	j := mustEnqueue(t, s, store.EnqueueRequest{
		QueueName: "  q  ",
		MutexKeys: []string{" site:a ", "site:a", "", " group:g "},
	})
	if j.QueueName != "q" {
		t.Fatalf("queue name not trimmed: %q", j.QueueName)
	}
	if len(j.MutexKeys) != 2 || j.MutexKeys[0] != "site:a" || j.MutexKeys[1] != "group:g" {
		t.Fatalf("mutex keys not normalized: %v", j.MutexKeys)
	}
	if j.MaxAttempts != store.DefaultMaxAttempts {
		t.Fatalf("max attempts default: %d", j.MaxAttempts)
	}
	if _, err := s.Enqueue(ctx, store.EnqueueRequest{QueueName: "q", MaxAttempts: store.MaxAttemptsLimit + 1}); !errors.Is(err, store.ErrInvalidRequest) {
		t.Fatalf("too many attempts: want ErrInvalidRequest, got %v", err)
	}
	if _, err := s.Enqueue(ctx, store.EnqueueRequest{QueueName: "nope"}); !errors.Is(err, store.ErrQueueNotFound) {
		t.Fatalf("unknown queue: want ErrQueueNotFound, got %v", err)
	}
}

func TestDedupeOnlyMergesActiveJobs(t *testing.T) {
	ctx := context.Background()
	s := memstore.New()
	mustQueue(t, s, store.QueueConfig{Name: "q", MaxRunning: 4, Capacity: 10, LeaseMS: 60000})

	first := mustEnqueue(t, s, store.EnqueueRequest{QueueName: "q", DedupeKey: "page:1"})
	again := mustEnqueue(t, s, store.EnqueueRequest{QueueName: "q", DedupeKey: "page:1"})
	if first.ID != again.ID {
		t.Fatalf("dedupe failed: %d != %d", first.ID, again.ID)
	}

	j := mustClaim(t, s, "q")
	// running 也是未结束状态，继续合并
	if dup := mustEnqueue(t, s, store.EnqueueRequest{QueueName: "q", DedupeKey: "page:1"}); dup.ID != j.ID {
		t.Fatalf("dedupe while running failed: %d", dup.ID)
	}
	if err := s.Complete(ctx, j.ID, j.LeaseToken); err != nil {
		t.Fatalf("complete: %v", err)
	}
	// 结束后同键可以重新入队
	next := mustEnqueue(t, s, store.EnqueueRequest{QueueName: "q", DedupeKey: "page:1"})
	if next.ID == first.ID {
		t.Fatalf("finished job should no longer dedupe, reused id %d", next.ID)
	}
}

func TestCapacityCountsOnlyWaitingJobs(t *testing.T) {
	ctx := context.Background()
	s := memstore.New()
	mustQueue(t, s, store.QueueConfig{Name: "q", MaxRunning: 8, Capacity: 2, LeaseMS: 60000})

	mustEnqueue(t, s, store.EnqueueRequest{QueueName: "q", DedupeKey: "a"})
	mustEnqueue(t, s, store.EnqueueRequest{QueueName: "q", DedupeKey: "b"})
	if _, err := s.Enqueue(ctx, store.EnqueueRequest{QueueName: "q", DedupeKey: "c"}); !errors.Is(err, store.ErrQueueFull) {
		t.Fatalf("want ErrQueueFull, got %v", err)
	}

	// running 任务不占容量：领走一条后，等待容量空出一格
	j := mustClaim(t, s, "q")
	mustEnqueue(t, s, store.EnqueueRequest{QueueName: "q", DedupeKey: "c"})
	if _, err := s.Enqueue(ctx, store.EnqueueRequest{QueueName: "q", DedupeKey: "d"}); !errors.Is(err, store.ErrQueueFull) {
		t.Fatalf("want ErrQueueFull after refill, got %v", err)
	}
	if err := s.Complete(ctx, j.ID, j.LeaseToken); err != nil {
		t.Fatalf("complete: %v", err)
	}
}

func TestPriorityOrderAndReserveSlots(t *testing.T) {
	ctx := context.Background()
	s := memstore.New()
	mustQueue(t, s, store.QueueConfig{Name: "q", MaxRunning: 2, Capacity: 100, LeaseMS: 60000, ReserveSlots: 1})

	low := mustEnqueue(t, s, store.EnqueueRequest{QueueName: "q", DedupeKey: "low", Priority: -1})
	normal := mustEnqueue(t, s, store.EnqueueRequest{QueueName: "q", DedupeKey: "normal", Priority: 0})
	high := mustEnqueue(t, s, store.EnqueueRequest{QueueName: "q", DedupeKey: "high", Priority: 10})

	// 高优先领
	claimedHigh := mustClaim(t, s, "q")
	if claimedHigh.ID != high.ID {
		t.Fatalf("want high priority job %d first, got %d", high.ID, claimedHigh.ID)
	}
	// 剩 1 个槽位是保底槽：负优先级必须让路，正常任务可领
	got := mustClaim(t, s, "q")
	if got.ID != normal.ID {
		t.Fatalf("want normal job %d, got %d", normal.ID, got.ID)
	}
	if lowPri := mustClaimOrNil(t, s, "q"); lowPri != nil {
		t.Fatalf("low priority job must not take reserve slot, got %d", lowPri.ID)
	}

	if err := s.Complete(ctx, claimedHigh.ID, claimedHigh.LeaseToken); err != nil {
		t.Fatalf("complete high: %v", err)
	}
	// normal 仍占着一个槽位，剩下的依旧是保底槽，低优继续让路
	if j := mustClaimOrNil(t, s, "q"); j != nil {
		t.Fatalf("low priority must keep yielding while only reserve slot left, got %d", j.ID)
	}
	if err := s.Complete(ctx, got.ID, got.LeaseToken); err != nil {
		t.Fatalf("complete normal: %v", err)
	}
	// 槽位全部空出后低优任务才能跑
	got = mustClaim(t, s, "q")
	if got.ID != low.ID {
		t.Fatalf("want low priority job %d, got %d", low.ID, got.ID)
	}
}

func mustClaimOrNil(t *testing.T, s *memstore.MemoryStore, queue string) *store.Job {
	t.Helper()
	j, err := s.Claim(context.Background(), queue)
	if err != nil {
		t.Fatalf("claim %q: %v", queue, err)
	}
	return j
}

func TestMutexIsGlobalAcrossQueues(t *testing.T) {
	ctx := context.Background()
	s := memstore.New()
	mustQueue(t, s, store.QueueConfig{Name: "http", MaxRunning: 4, Capacity: 10, LeaseMS: 60000})
	mustQueue(t, s, store.QueueConfig{Name: "browser", MaxRunning: 4, Capacity: 10, LeaseMS: 60000})

	httpJob := mustEnqueue(t, s, store.EnqueueRequest{QueueName: "http", DedupeKey: "h", MutexKeys: []string{"site:apnews"}})
	browserJob := mustEnqueue(t, s, store.EnqueueRequest{QueueName: "browser", DedupeKey: "b", MutexKeys: []string{"site:apnews"}})

	first := mustClaim(t, s, "http")
	if _, err := s.Claim(ctx, "browser"); err != nil {
		t.Fatalf("claim browser: %v", err)
	} else if j, _ := s.Claim(ctx, "browser"); j != nil {
		t.Fatalf("cross-queue mutex ignored, got job %d", j.ID)
	}
	if err := s.Complete(ctx, first.ID, first.LeaseToken); err != nil {
		t.Fatalf("complete: %v", err)
	}
	second := mustClaim(t, s, "browser")
	if second.ID != browserJob.ID || httpJob.ID == second.ID {
		t.Fatalf("expected browser job %d after lock release, got %d", browserJob.ID, second.ID)
	}
}

func TestPurgeAndDeleteSemantics(t *testing.T) {
	ctx := context.Background()
	s := memstore.New()
	mustQueue(t, s, store.QueueConfig{Name: "q", MaxRunning: 4, Capacity: 10, LeaseMS: 60000})

	claimed := mustEnqueue(t, s, store.EnqueueRequest{QueueName: "q", DedupeKey: "running", MutexKeys: []string{"site:a"}})
	mustEnqueue(t, s, store.EnqueueRequest{QueueName: "q", DedupeKey: "waiting"})
	mustEnqueue(t, s, store.EnqueueRequest{QueueName: "q", DedupeKey: "waiting2"})
	j := mustClaim(t, s, "q")
	if j.ID != claimed.ID {
		t.Fatalf("claim mismatch")
	}

	purged, err := s.PurgeQueue(ctx, "q")
	if err != nil || purged != 2 {
		t.Fatalf("purge: purged=%d err=%v", purged, err)
	}
	st := queueStats(t, s, "q")
	if st.Running != 1 || st.Queued != 0 {
		t.Fatalf("purge touched running job or left waiting jobs: %+v", st)
	}

	// 清空后幂等索引也必须释放
	re := mustEnqueue(t, s, store.EnqueueRequest{QueueName: "q", DedupeKey: "waiting"})
	if re.ID == claimed.ID {
		t.Fatalf("purged dedupe key still merged into running job")
	}

	// 有 running 任务时非强制删除被拒绝
	if err := s.DeleteQueue(ctx, "q", false); !errors.Is(err, store.ErrQueueBusy) {
		t.Fatalf("want ErrQueueBusy, got %v", err)
	}
	// 强制删除会连 running 任务一起清掉，并释放互斥键
	if err := s.DeleteQueue(ctx, "q", true); err != nil {
		t.Fatalf("force delete: %v", err)
	}
	if _, err := s.ListJobs(ctx, store.JobFilter{QueueName: "q"}); !errors.Is(err, store.ErrQueueNotFound) {
		t.Fatalf("want ErrQueueNotFound after delete, got %v", err)
	}
	mustQueue(t, s, store.QueueConfig{Name: "q2", MaxRunning: 4, Capacity: 10, LeaseMS: 60000})
	other := mustEnqueue(t, s, store.EnqueueRequest{QueueName: "q2", DedupeKey: "x", MutexKeys: []string{"site:a"}})
	if got := mustClaim(t, s, "q2"); got.ID != other.ID {
		t.Fatalf("mutex not released by force delete")
	}
}

func TestListJobsFilterAndPagination(t *testing.T) {
	ctx := context.Background()
	s := memstore.New()
	mustQueue(t, s, store.QueueConfig{Name: "q", MaxRunning: 4, Capacity: 50, LeaseMS: 60000})
	for i := 0; i < 3; i++ {
		mustEnqueue(t, s, store.EnqueueRequest{QueueName: "q", DedupeKey: "hot-" + string(rune('a'+i)), Priority: 5})
	}
	for i := 0; i < 2; i++ {
		mustEnqueue(t, s, store.EnqueueRequest{QueueName: "q", DedupeKey: "cold-" + string(rune('a'+i))})
	}
	running := mustClaim(t, s, "q")

	page, err := s.ListJobs(ctx, store.JobFilter{QueueName: "q", Limit: 2})
	if err != nil {
		t.Fatalf("list: %v", err)
	}
	if page.Total != 5 || len(page.Jobs) != 2 || page.Limit != 2 {
		t.Fatalf("page meta: total=%d len=%d limit=%d", page.Total, len(page.Jobs), page.Limit)
	}
	// 运行中排最前，其余按优先级降序
	if page.Jobs[0].ID != running.ID || page.Jobs[0].Status != store.StatusRunning {
		t.Fatalf("running job should be first: %+v", page.Jobs[0])
	}
	if page.Jobs[1].Priority != 5 {
		t.Fatalf("expected high priority second, got priority %d", page.Jobs[1].Priority)
	}

	page, err = s.ListJobs(ctx, store.JobFilter{QueueName: "q", Offset: 4, Limit: 2})
	if err != nil || page.Total != 5 || len(page.Jobs) != 1 {
		t.Fatalf("offset page: %+v err=%v", page, err)
	}
	page, err = s.ListJobs(ctx, store.JobFilter{QueueName: "q", Status: store.StatusQueued})
	if err != nil || page.Total != 4 {
		t.Fatalf("status filter: total=%d err=%v", page.Total, err)
	}
	for _, j := range page.Jobs {
		if j.Status != store.StatusQueued || j.BlockReason == "" {
			t.Fatalf("queued job should carry block reason: %+v", j)
		}
	}
	page, err = s.ListJobs(ctx, store.JobFilter{Limit: 10_000})
	if err != nil || page.Limit != store.MaxJobPageLimit {
		t.Fatalf("limit should be clamped to %d, got %d", store.MaxJobPageLimit, page.Limit)
	}
	if _, err := s.ListJobs(ctx, store.JobFilter{QueueName: "missing"}); !errors.Is(err, store.ErrQueueNotFound) {
		t.Fatalf("want ErrQueueNotFound, got %v", err)
	}
}

func TestTransferGuards(t *testing.T) {
	ctx := context.Background()
	s := memstore.New()
	mustQueue(t, s, store.QueueConfig{Name: "a", MaxRunning: 4, Capacity: 10, LeaseMS: 60000})
	mustQueue(t, s, store.QueueConfig{Name: "b", MaxRunning: 4, Capacity: 10, LeaseMS: 60000})

	job := mustEnqueue(t, s, store.EnqueueRequest{QueueName: "a", DedupeKey: "k", MutexKeys: []string{"site:x"}})
	claimed := mustClaim(t, s, "a")

	if err := s.Transfer(ctx, claimed.ID, claimed.LeaseToken, "a"); !errors.Is(err, store.ErrInvalidRequest) {
		t.Fatalf("same queue transfer: want ErrInvalidRequest, got %v", err)
	}
	if err := s.Transfer(ctx, claimed.ID, claimed.LeaseToken, "missing"); !errors.Is(err, store.ErrQueueNotFound) {
		t.Fatalf("unknown target: want ErrQueueNotFound, got %v", err)
	}

	// 目标队列已存在同幂等键的未结束任务 -> 换道会破坏去重，必须拒绝
	blocker := mustEnqueue(t, s, store.EnqueueRequest{QueueName: "b", DedupeKey: "k"})
	if err := s.Transfer(ctx, claimed.ID, claimed.LeaseToken, "b"); !errors.Is(err, store.ErrDedupeConflict) {
		t.Fatalf("want ErrDedupeConflict, got %v", err)
	}
	if err := s.Complete(ctx, blocker.ID, mustClaim(t, s, "b").LeaseToken); err != nil {
		t.Fatalf("complete blocker: %v", err)
	}
	// 阻塞解除后换道成功：释放租约、保留互斥键、重置尝试次数
	if err := s.Transfer(ctx, claimed.ID, claimed.LeaseToken, "b"); err != nil {
		t.Fatalf("transfer: %v", err)
	}
	moved := mustClaim(t, s, "b")
	if moved.ID != job.ID || moved.Attempts != 1 || moved.PriorAttempts != 1 || moved.Status != store.StatusRunning {
		t.Fatalf("transferred job unexpected: %+v", moved)
	}
}

func TestStatsCounters(t *testing.T) {
	ctx := context.Background()
	s := memstore.New()
	mustQueue(t, s, store.QueueConfig{Name: "q", MaxRunning: 4, Capacity: 10, LeaseMS: 60000})
	mustEnqueue(t, s, store.EnqueueRequest{QueueName: "q", DedupeKey: "1"})
	mustEnqueue(t, s, store.EnqueueRequest{QueueName: "q", DedupeKey: "2"})
	mustEnqueue(t, s, store.EnqueueRequest{QueueName: "q", DedupeKey: "3"})

	done := mustClaim(t, s, "q")
	failed := mustClaim(t, s, "q")
	if err := s.Complete(ctx, done.ID, done.LeaseToken); err != nil {
		t.Fatalf("complete: %v", err)
	}
	if err := s.Fail(ctx, failed.ID, failed.LeaseToken, 0, "boom"); err != nil {
		t.Fatalf("fail: %v", err)
	}
	st := queueStats(t, s, "q")
	if st.Queued != 1 || st.RetryWait != 1 || st.Running != 0 || st.Succeeded != 1 || st.Dead != 0 {
		t.Fatalf("stats mismatch: %+v", st)
	}
}

// Package memstore 提供进程内、并发安全的 Store 实现。
//
// 数据只存一份（jobs），另外维护三张索引，避免每次操作全表扫描：
//   - queueState.pending / running：领取、清空、计数只看本队列；
//   - locks：互斥键 -> 持有者集合，领取时不必遍历所有任务；
//   - dedupe：队列 + 幂等键 -> 任务 ID，入队去重 O(1)。
//
// 所有索引与计数字段只在 setStatus/detach/attach 这一条状态机里更新，
// 从结构上避免"索引与任务状态不一致"。
package memstore

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"fmt"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/windf1y/leaseq/internal/store"
)

var _ store.Store = (*MemoryStore)(nil)

// Option 调整 MemoryStore 的行为。
type Option func(*MemoryStore)

// WithClock 替换时间来源，便于测试中确定性地推进租约与退避，无需 sleep。
func WithClock(now func() time.Time) Option {
	return func(m *MemoryStore) {
		if now != nil {
			m.now = now
		}
	}
}

type queueState struct {
	cfg     store.QueueConfig
	pending map[int64]struct{} // queued / retry_wait / waiting_transfer
	running map[int64]struct{} // 持有租约
	counts  map[store.JobStatus]int
}

type MemoryStore struct {
	mu     sync.Mutex
	now    func() time.Time
	nextID int64
	queues map[string]*queueState
	jobs   map[int64]*store.Job
	locks  map[string]map[int64]struct{} // 互斥键 -> 持有者（running/waiting_transfer）
	dedupe map[string]map[string]int64   // 队列 -> 幂等键 -> 未结束的任务 ID
}

func New(opts ...Option) *MemoryStore {
	m := &MemoryStore{
		now:    time.Now,
		nextID: 1,
		queues: make(map[string]*queueState),
		jobs:   make(map[int64]*store.Job),
		locks:  make(map[string]map[int64]struct{}),
		dedupe: make(map[string]map[string]int64),
	}
	for _, opt := range opts {
		opt(m)
	}
	return m
}

func newQueueState(cfg store.QueueConfig) *queueState {
	return &queueState{
		cfg:     cfg,
		pending: make(map[int64]struct{}),
		running: make(map[int64]struct{}),
		counts:  make(map[store.JobStatus]int, 6),
	}
}

// ==================== 队列生命周期 ====================

func (m *MemoryStore) UpsertQueue(_ context.Context, cfg store.QueueConfig) error {
	m.mu.Lock()
	defer m.mu.Unlock()

	cfg.Name = strings.TrimSpace(cfg.Name)
	q := m.queues[cfg.Name]
	var existing *store.QueueConfig
	if q != nil {
		existing = &q.cfg
	}
	if err := cfg.Normalize(existing); err != nil {
		return err
	}
	if q == nil {
		m.queues[cfg.Name] = newQueueState(cfg)
		return nil
	}
	q.cfg = cfg
	return nil
}

func (m *MemoryStore) SetQueuePaused(_ context.Context, name string, paused bool) error {
	m.mu.Lock()
	defer m.mu.Unlock()

	q, ok := m.queues[strings.TrimSpace(name)]
	if !ok {
		return store.ErrQueueNotFound
	}
	q.cfg.Paused = paused
	return nil
}

// PurgeQueue 清空等待中的任务（running 任务不受影响）。
func (m *MemoryStore) PurgeQueue(_ context.Context, name string) (int, error) {
	m.mu.Lock()
	defer m.mu.Unlock()

	q, ok := m.queues[strings.TrimSpace(name)]
	if !ok {
		return 0, store.ErrQueueNotFound
	}
	purged := 0
	for id := range q.pending {
		j := m.jobs[id]
		if j == nil {
			continue
		}
		m.detach(q, j) // 释放 waiting_transfer 占住的互斥键与幂等键
		delete(m.jobs, id)
		purged++
	}
	return purged, nil
}

func (m *MemoryStore) DeleteQueue(_ context.Context, name string, force bool) error {
	m.mu.Lock()
	defer m.mu.Unlock()

	name = strings.TrimSpace(name)
	q, ok := m.queues[name]
	if !ok {
		return store.ErrQueueNotFound
	}
	if !force && len(q.running) > 0 {
		return store.ErrQueueBusy
	}
	for id := range q.pending {
		if j := m.jobs[id]; j != nil {
			m.detach(q, j)
			delete(m.jobs, id)
		}
	}
	for id := range q.running {
		if j := m.jobs[id]; j != nil {
			m.detach(q, j)
			delete(m.jobs, id)
		}
	}
	delete(m.queues, name)
	delete(m.dedupe, name)
	return nil
}

func (m *MemoryStore) ListQueues(_ context.Context) ([]store.QueueStats, error) {
	m.mu.Lock()
	defer m.mu.Unlock()

	m.reapLocked(m.now())

	names := make([]string, 0, len(m.queues))
	for name := range m.queues {
		names = append(names, name)
	}
	sort.Strings(names)

	res := make([]store.QueueStats, 0, len(names))
	for _, name := range names {
		q := m.queues[name]
		res = append(res, store.QueueStats{
			Config:          q.cfg,
			Queued:          q.counts[store.StatusQueued],
			Running:         q.counts[store.StatusRunning],
			RetryWait:       q.counts[store.StatusRetryWait],
			WaitingTransfer: q.counts[store.StatusWaitingTransfer],
			Succeeded:       q.counts[store.StatusSucceeded],
			Dead:            q.counts[store.StatusDead],
		})
	}
	return res, nil
}

// ListJobs 返回过滤后的任务分页，并为等待中的任务实时诊断"卡在哪道闸门"。
func (m *MemoryStore) ListJobs(_ context.Context, f store.JobFilter) (store.JobPage, error) {
	m.mu.Lock()
	defer m.mu.Unlock()

	now := m.now()
	m.reapLocked(now)

	f.QueueName = strings.TrimSpace(f.QueueName)
	if f.QueueName != "" {
		if _, ok := m.queues[f.QueueName]; !ok {
			return store.JobPage{}, store.ErrQueueNotFound
		}
	}
	limit := f.Limit
	if limit <= 0 {
		limit = store.DefaultJobPageLimit
	}
	if limit > store.MaxJobPageLimit {
		limit = store.MaxJobPageLimit
	}
	offset := f.Offset
	if offset < 0 {
		offset = 0
	}

	matched := make([]*store.Job, 0, len(m.jobs))
	for _, j := range m.jobs {
		if f.QueueName != "" && j.QueueName != f.QueueName {
			continue
		}
		if f.ActiveOnly && !j.Status.IsActive() {
			continue
		}
		if f.Status != "" && j.Status != f.Status {
			continue
		}
		matched = append(matched, j)
	}
	sort.Slice(matched, func(i, k int) bool {
		a, b := matched[i], matched[k]
		if rank(a.Status) != rank(b.Status) {
			return rank(a.Status) < rank(b.Status)
		}
		if a.Priority != b.Priority {
			return a.Priority > b.Priority
		}
		return a.ID > b.ID
	})

	total := len(matched)
	start := min(offset, total)
	end := min(start+limit, total)
	page := store.JobPage{Total: total, Limit: limit, Offset: offset, Jobs: make([]store.Job, 0, end-start)}
	for _, j := range matched[start:end] {
		cp := cloneJob(j)
		if q := m.queues[cp.QueueName]; q != nil && cp.Status.IsPending() {
			cp.BlockReason = m.blockReason(q, cp, now)
		}
		page.Jobs = append(page.Jobs, *cp)
	}
	return page, nil
}

// ==================== 任务流转与租约内核 ====================

func (m *MemoryStore) Enqueue(_ context.Context, req store.EnqueueRequest) (*store.Job, error) {
	if err := req.Normalize(); err != nil {
		return nil, err
	}

	m.mu.Lock()
	defer m.mu.Unlock()

	q, ok := m.queues[req.QueueName]
	if !ok {
		return nil, store.ErrQueueNotFound
	}
	// 1. 幂等合并：同队列同键且未结束的任务直接返回，不重复建单。
	if req.DedupeKey != "" {
		if id, ok := m.lookupDedupe(req.QueueName, req.DedupeKey); ok {
			return cloneJob(m.jobs[id]), nil
		}
	}
	// 2. 容量背压只统计等待中的任务。
	if len(q.pending) >= q.cfg.Capacity {
		return nil, store.ErrQueueFull
	}

	now := m.now()
	job := &store.Job{
		ID:            m.nextID,
		QueueName:     req.QueueName,
		DedupeKey:     req.DedupeKey,
		MutexKeys:     req.MutexKeys,
		Priority:      req.Priority,
		Status:        store.StatusQueued,
		Payload:       append([]byte(nil), req.Payload...),
		MaxAttempts:   req.MaxAttempts,
		NextAttemptAt: now,
		CreatedAt:     now,
		UpdatedAt:     now,
	}
	m.nextID++
	m.jobs[job.ID] = job
	m.attach(q, job)
	return cloneJob(job), nil
}

// Claim 领取一条可运行任务。没有可领任务时返回 (nil, nil)。
func (m *MemoryStore) Claim(_ context.Context, queueName string) (*store.Job, error) {
	m.mu.Lock()
	defer m.mu.Unlock()

	now := m.now()
	m.reapLocked(now)

	q, ok := m.queues[strings.TrimSpace(queueName)]
	if !ok {
		return nil, store.ErrQueueNotFound
	}
	if q.cfg.Paused || len(q.pending) == 0 {
		return nil, nil
	}
	running := q.counts[store.StatusRunning]
	if running >= q.cfg.MaxRunning {
		return nil, nil
	}
	// 负优先级任务只能用非保底槽位；保底槽位数量已在配置校验时限制为 < max_running。
	lowPriorityCeiling := q.cfg.MaxRunning - q.cfg.ReserveSlots

	var best *store.Job
	for id := range q.pending {
		j := m.jobs[id]
		if j == nil || !j.Status.IsPending() || now.Before(j.NextAttemptAt) {
			continue
		}
		if j.Priority < 0 && running >= lowPriorityCeiling {
			continue
		}
		if m.mutexConflicted(j) {
			continue
		}
		if best == nil || betterCandidate(j, best) {
			best = j
		}
	}
	if best == nil {
		return nil, nil
	}

	best.Attempts++
	best.LeaseToken = newToken()
	best.LeaseUntil = now.Add(m.leaseOf(q))
	best.UpdatedAt = now
	m.setStatus(q, best, store.StatusRunning)
	return cloneJob(best), nil
}

func (m *MemoryStore) Heartbeat(_ context.Context, jobID int64, leaseToken string) error {
	m.mu.Lock()
	defer m.mu.Unlock()

	now := m.now()
	j, err := m.verifyLeaseLocked(jobID, leaseToken, now)
	if err != nil {
		return err
	}
	q := m.queues[j.QueueName]
	if q == nil {
		return store.ErrQueueNotFound
	}
	j.LeaseUntil = now.Add(m.leaseOf(q))
	j.UpdatedAt = now
	return nil
}

func (m *MemoryStore) Complete(_ context.Context, jobID int64, leaseToken string) error {
	m.mu.Lock()
	defer m.mu.Unlock()

	now := m.now()
	j, err := m.verifyLeaseLocked(jobID, leaseToken, now)
	if err != nil {
		return err
	}
	q := m.queues[j.QueueName]
	if q == nil {
		return store.ErrQueueNotFound
	}
	j.LeaseToken = ""
	j.LeaseUntil = time.Time{}
	j.UpdatedAt = now
	m.setStatus(q, j, store.StatusSucceeded)
	return nil
}

func (m *MemoryStore) Fail(_ context.Context, jobID int64, leaseToken string, backoff time.Duration, errMsg string) error {
	m.mu.Lock()
	defer m.mu.Unlock()

	now := m.now()
	j, err := m.verifyLeaseLocked(jobID, leaseToken, now)
	if err != nil {
		return err
	}
	q := m.queues[j.QueueName]
	if q == nil {
		return store.ErrQueueNotFound
	}
	if backoff < 0 {
		backoff = 0
	}
	j.LastError = errMsg
	j.LeaseToken = ""
	j.LeaseUntil = time.Time{}
	j.UpdatedAt = now
	if j.Attempts >= j.MaxAttempts {
		m.setStatus(q, j, store.StatusDead)
		return nil
	}
	j.NextAttemptAt = now.Add(backoff)
	m.setStatus(q, j, store.StatusRetryWait)
	return nil
}

// Defer 延期重排（下游限频、机器繁忙等）：退还本次尝试次数并进入退避。
func (m *MemoryStore) Defer(_ context.Context, jobID int64, leaseToken string, delay time.Duration, reason string) error {
	m.mu.Lock()
	defer m.mu.Unlock()

	now := m.now()
	j, err := m.verifyLeaseLocked(jobID, leaseToken, now)
	if err != nil {
		return err
	}
	q := m.queues[j.QueueName]
	if q == nil {
		return store.ErrQueueNotFound
	}
	if delay < 0 {
		delay = 0
	}
	if j.Attempts > 0 {
		j.Attempts--
	}
	j.LastError = reason
	j.LeaseToken = ""
	j.LeaseUntil = time.Time{}
	j.NextAttemptAt = now.Add(delay)
	j.UpdatedAt = now
	m.setStatus(q, j, store.StatusRetryWait)
	return nil
}

// Transfer 跨队列换道：立刻交还当前租约与槽位，但保留互斥键，避免同站任务被并发抓取。
func (m *MemoryStore) Transfer(_ context.Context, jobID int64, leaseToken string, targetQueue string) error {
	m.mu.Lock()
	defer m.mu.Unlock()

	targetQueue = strings.TrimSpace(targetQueue)
	target, ok := m.queues[targetQueue]
	if !ok {
		return store.ErrQueueNotFound
	}
	now := m.now()
	j, err := m.verifyLeaseLocked(jobID, leaseToken, now)
	if err != nil {
		return err
	}
	if targetQueue == j.QueueName {
		return store.ErrInvalidRequest
	}
	// 目标队列已有同幂等键的未结束任务：换过去会破坏"同键只留一条"的约定。
	if j.DedupeKey != "" {
		if id, ok := m.lookupDedupe(targetQueue, j.DedupeKey); ok && id != j.ID {
			return store.ErrDedupeConflict
		}
	}
	src := m.queues[j.QueueName]
	if src == nil {
		return store.ErrQueueNotFound
	}

	m.detach(src, j)
	j.QueueName = targetQueue
	j.Status = store.StatusWaitingTransfer
	j.PriorAttempts += j.Attempts
	j.Attempts = 0 // 新通道重新计次，避免浏览器通道被 HTTP 失败次数拖死
	j.LeaseToken = ""
	j.LeaseUntil = time.Time{}
	j.NextAttemptAt = now
	j.UpdatedAt = now
	m.attach(target, j)
	return nil
}

// Retry 把死信任务重新放回等待队列，并重置尝试次数与等待时间。
func (m *MemoryStore) Retry(_ context.Context, jobID int64) error {
	m.mu.Lock()
	defer m.mu.Unlock()

	j, ok := m.jobs[jobID]
	if !ok {
		return store.ErrJobNotFound
	}
	if j.Status != store.StatusDead {
		return fmt.Errorf("%w: only dead jobs can be retried", store.ErrInvalidRequest)
	}
	q := m.queues[j.QueueName]
	if q == nil {
		return store.ErrQueueNotFound
	}
	if len(q.pending) >= q.cfg.Capacity {
		return store.ErrQueueFull
	}
	if j.DedupeKey != "" {
		if id, ok := m.lookupDedupe(j.QueueName, j.DedupeKey); ok && id != j.ID {
			return store.ErrDedupeConflict
		}
	}
	now := m.now()
	j.Attempts = 0
	j.PriorAttempts = 0
	j.NextAttemptAt = now
	j.UpdatedAt = now
	m.setStatus(q, j, store.StatusQueued)
	return nil
}

// ==================== 后台维护 ====================

func (m *MemoryStore) ReapExpiredLeases(_ context.Context) (int, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.reapLocked(m.now()), nil
}

// PruneFinished 清理 UpdatedAt 早于 before 的已结束任务（succeeded/dead），防止内存无界增长。
func (m *MemoryStore) PruneFinished(_ context.Context, before time.Time) (int, error) {
	m.mu.Lock()
	defer m.mu.Unlock()

	pruned := 0
	for id, j := range m.jobs {
		if j.Status.IsActive() || !j.UpdatedAt.Before(before) {
			continue
		}
		if q := m.queues[j.QueueName]; q != nil {
			m.detach(q, j)
		}
		delete(m.jobs, id)
		pruned++
	}
	return pruned, nil
}

// ==================== 状态机：索引与计数的唯一入口 ====================

// setStatus 是任务状态变更的唯一入口，负责同步 pending/running/计数/互斥锁/幂等索引。
func (m *MemoryStore) setStatus(q *queueState, j *store.Job, next store.JobStatus) {
	m.detach(q, j)
	j.Status = next
	m.attach(q, j)
}

func (m *MemoryStore) detach(q *queueState, j *store.Job) {
	old := j.Status
	q.counts[old]--
	if old.IsPending() {
		delete(q.pending, j.ID)
	} else if old == store.StatusRunning {
		delete(q.running, j.ID)
	}
	if old.HoldsMutex() {
		m.releaseLocks(j)
	}
	m.dropDedupe(q.cfg.Name, j)
}

func (m *MemoryStore) attach(q *queueState, j *store.Job) {
	s := j.Status
	q.counts[s]++
	if s.IsPending() {
		q.pending[j.ID] = struct{}{}
	} else if s == store.StatusRunning {
		q.running[j.ID] = struct{}{}
	}
	if s.HoldsMutex() {
		m.holdLocks(j)
	}
	if s.IsActive() && j.DedupeKey != "" {
		keys := m.dedupe[q.cfg.Name]
		if keys == nil {
			keys = make(map[string]int64)
			m.dedupe[q.cfg.Name] = keys
		}
		keys[j.DedupeKey] = j.ID
	}
}

func (m *MemoryStore) holdLocks(j *store.Job) {
	for _, key := range j.MutexKeys {
		holders := m.locks[key]
		if holders == nil {
			holders = make(map[int64]struct{})
			m.locks[key] = holders
		}
		holders[j.ID] = struct{}{}
	}
}

func (m *MemoryStore) releaseLocks(j *store.Job) {
	for _, key := range j.MutexKeys {
		holders := m.locks[key]
		if holders == nil {
			continue
		}
		delete(holders, j.ID)
		if len(holders) == 0 {
			delete(m.locks, key)
		}
	}
}

func (m *MemoryStore) dropDedupe(queueName string, j *store.Job) {
	if j.DedupeKey == "" {
		return
	}
	keys := m.dedupe[queueName]
	if keys == nil {
		return
	}
	if id, ok := keys[j.DedupeKey]; ok && id == j.ID {
		delete(keys, j.DedupeKey)
		if len(keys) == 0 {
			delete(m.dedupe, queueName)
		}
	}
}

// lookupDedupe 返回仍然有效的幂等映射；顺手清理指向已结束任务的陈旧条目。
func (m *MemoryStore) lookupDedupe(queueName, dedupeKey string) (int64, bool) {
	keys := m.dedupe[queueName]
	if keys == nil {
		return 0, false
	}
	id, ok := keys[dedupeKey]
	if !ok {
		return 0, false
	}
	j := m.jobs[id]
	if j == nil || !j.Status.IsActive() {
		delete(keys, dedupeKey)
		if len(keys) == 0 {
			delete(m.dedupe, queueName)
		}
		return 0, false
	}
	return id, true
}

// ==================== 内部辅助 ====================

func (m *MemoryStore) verifyLeaseLocked(jobID int64, token string, now time.Time) (*store.Job, error) {
	j, ok := m.jobs[jobID]
	if !ok {
		return nil, store.ErrJobNotFound
	}
	// Fencing 核心：状态必须是 running、令牌匹配且租约未过期，过期令牌绝不允许复活。
	if j.Status != store.StatusRunning || token == "" || j.LeaseToken != token || !now.Before(j.LeaseUntil) {
		return nil, store.ErrLeaseInvalid
	}
	return j, nil
}

func (m *MemoryStore) reapLocked(now time.Time) int {
	reaped := 0
	for _, q := range m.queues {
		for id := range q.running {
			j := m.jobs[id]
			if j == nil {
				delete(q.running, id)
				continue
			}
			if now.Before(j.LeaseUntil) {
				continue
			}
			j.LeaseToken = ""
			j.LeaseUntil = time.Time{}
			j.LastError = "lease expired (worker crashed or stopped heartbeating)"
			j.UpdatedAt = now
			if j.Attempts >= j.MaxAttempts {
				m.setStatus(q, j, store.StatusDead)
			} else {
				j.NextAttemptAt = now
				m.setStatus(q, j, store.StatusRetryWait)
			}
			reaped++
		}
	}
	return reaped
}

// mutexConflicted 判断任务自己之外的活跃任务是否占用了它的任一互斥键。
func (m *MemoryStore) mutexConflicted(j *store.Job) bool {
	for _, key := range j.MutexKeys {
		for holder := range m.locks[key] {
			if holder != j.ID {
				return true
			}
		}
	}
	return false
}

func (m *MemoryStore) blockReason(q *queueState, j *store.Job, now time.Time) string {
	if q.cfg.Paused {
		return "队列已暂停派发"
	}
	if now.Before(j.NextAttemptAt) {
		return "退避冷却中，剩余 " + strconv.FormatFloat(j.NextAttemptAt.Sub(now).Seconds(), 'f', 1, 64) + "s"
	}
	for _, key := range j.MutexKeys {
		if holder := m.otherHolder(key, j.ID); holder != 0 {
			return "互斥键 " + key + " 被任务 #" + strconv.FormatInt(holder, 10) + " 占用"
		}
	}
	running := q.counts[store.StatusRunning]
	if running >= q.cfg.MaxRunning {
		return "并发槽位已满 (" + strconv.Itoa(running) + "/" + strconv.Itoa(q.cfg.MaxRunning) + ")"
	}
	if j.Priority < 0 && running >= q.cfg.MaxRunning-q.cfg.ReserveSlots {
		return "低优任务让路：仅剩 " + strconv.Itoa(q.cfg.ReserveSlots) + " 个保底槽位"
	}
	if j.Status == store.StatusWaitingTransfer {
		return "已换道至本队列，等待 worker 领取"
	}
	return "就绪，等待领取"
}

func (m *MemoryStore) otherHolder(key string, self int64) int64 {
	var pick int64
	for holder := range m.locks[key] {
		if holder == self {
			continue
		}
		if pick == 0 || holder < pick {
			pick = holder
		}
	}
	return pick
}

func (m *MemoryStore) leaseOf(q *queueState) time.Duration {
	return time.Duration(q.cfg.LeaseMS) * time.Millisecond
}

func betterCandidate(a, b *store.Job) bool {
	if a.Priority != b.Priority {
		return a.Priority > b.Priority
	}
	if !a.NextAttemptAt.Equal(b.NextAttemptAt) {
		return a.NextAttemptAt.Before(b.NextAttemptAt)
	}
	return a.ID < b.ID
}

// rank 是任务列表的展示顺序：运行中 -> 换道等锁 -> 排队 -> 退避 -> 死信 -> 已完成。
func rank(s store.JobStatus) int {
	switch s {
	case store.StatusRunning:
		return 1
	case store.StatusWaitingTransfer:
		return 2
	case store.StatusQueued:
		return 3
	case store.StatusRetryWait:
		return 4
	case store.StatusDead:
		return 5
	case store.StatusSucceeded:
		return 6
	}
	return 7
}

func newToken() string {
	b := make([]byte, 16)
	_, _ = rand.Read(b)
	return hex.EncodeToString(b)
}

func cloneJob(j *store.Job) *store.Job {
	cp := *j
	cp.MutexKeys = append([]string(nil), j.MutexKeys...)
	cp.Payload = append([]byte(nil), j.Payload...)
	return &cp
}

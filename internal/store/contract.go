// Package store 定义队列的领域模型与存储契约。
//
// 换存储实现（SQLite / PostgreSQL / Redis）时必须保持以下语义：
//   - 租约是唯一的执行凭证：任何推进状态的操作都要同时校验 lease token 与有效期（fencing）。
//   - 互斥键全局生效：running 与 waiting_transfer 的持有者都占坑，跨队列也互斥。
//   - 容量只统计等待中的任务（queued/retry_wait/waiting_transfer），不包含 running。
//   - payload 是密封黑盒，存储层不解析、不修改其内容。
package store

import (
	"context"
	"errors"
	"time"
)

// 标准错误：上层统一用 errors.Is 判断，避免比对错误字符串。
var (
	ErrQueueNotFound  = errors.New("queue not found")
	ErrQueueFull      = errors.New("queue capacity reached")
	ErrQueueBusy      = errors.New("queue still has running jobs, pause or force delete")
	ErrJobNotFound    = errors.New("job not found")
	ErrLeaseInvalid   = errors.New("lease token mismatch or already expired")
	ErrInvalidConfig  = errors.New("invalid queue config")
	ErrInvalidRequest = errors.New("invalid request")
	ErrDedupeConflict = errors.New("job conflicts with an active job of the same dedupe key in target queue")
)

// JobStatus 任务生命周期状态。
type JobStatus string

const (
	StatusQueued          JobStatus = "queued"           // 刚入队，等待领取
	StatusRunning         JobStatus = "running"          // 已领取并持有租约
	StatusRetryWait       JobStatus = "retry_wait"       // 失败/延期，等待退避时间到期
	StatusWaitingTransfer JobStatus = "waiting_transfer" // 跨队列换道等待中：无租约，但仍占住互斥键
	StatusSucceeded       JobStatus = "succeeded"        // 成功结束
	StatusDead            JobStatus = "dead"             // 尝试次数耗尽，进入死信
)

// IsActive 任务是否尚未结束（会占用容量与幂等键）。
func (s JobStatus) IsActive() bool {
	switch s {
	case StatusQueued, StatusRunning, StatusRetryWait, StatusWaitingTransfer:
		return true
	}
	return false
}

// IsPending 任务是否在等待队列中（不持有租约）。
func (s JobStatus) IsPending() bool {
	switch s {
	case StatusQueued, StatusRetryWait, StatusWaitingTransfer:
		return true
	}
	return false
}

// HoldsMutex 该状态是否占住互斥键。
func (s JobStatus) HoldsMutex() bool {
	return s == StatusRunning || s == StatusWaitingTransfer
}

// Valid 是否为已定义的状态（供 HTTP 层校验过滤参数）。
func (s JobStatus) Valid() bool {
	switch s {
	case StatusQueued, StatusRunning, StatusRetryWait, StatusWaitingTransfer, StatusSucceeded, StatusDead:
		return true
	}
	return false
}

// QueueConfig 队列配置。
type QueueConfig struct {
	Name         string `json:"name"`          // 队列唯一名，如 "discover.page.http"
	MaxRunning   int    `json:"max_running"`   // 最大并发（同时持有租约的任务数）
	Capacity     int    `json:"capacity"`      // 最大等待容量，满了入队返回 ErrQueueFull
	LeaseMS      int    `json:"lease_ms"`      // 每次领取签发的租约时长（毫秒）
	ReserveSlots int    `json:"reserve_slots"` // 为 priority>=0 的任务保留的槽位数
	Paused       bool   `json:"paused"`        // 是否暂停派发（已入队任务保留）
}

// QueueStats 队列实时观测指标。
type QueueStats struct {
	Config          QueueConfig `json:"config"`
	Queued          int         `json:"queued"`
	Running         int         `json:"running"`
	RetryWait       int         `json:"retry_wait"`
	WaitingTransfer int         `json:"waiting_transfer"`
	Succeeded       int         `json:"succeeded"`
	Dead            int         `json:"dead"`
}

// Job 任务实体：调度面单 + 密封 payload。
type Job struct {
	ID            int64     `json:"id"`
	QueueName     string    `json:"queue_name"`
	DedupeKey     string    `json:"dedupe_key"` // 幂等键：同队列存在未结束的同键任务时自动合并
	MutexKeys     []string  `json:"mutex_keys"` // 互斥标签：如 ["site:apnews", "group:ap_cnn"]
	Priority      int       `json:"priority"`   // 越大越先领取；负数表示低优（不可占用保底槽位）
	Status        JobStatus `json:"status"`
	Payload       []byte    `json:"payload"` // 密封黑盒，存储层不解析
	PriorAttempts int       `json:"prior_attempts,omitempty"`
	Attempts      int       `json:"attempts"`     // 已尝试次数（每次领取 +1）
	MaxAttempts   int       `json:"max_attempts"` // 超过后进入 dead
	LeaseToken    string    `json:"lease_token"`  // 每次领取重新生成，用于 fencing
	LeaseUntil    time.Time `json:"lease_until"`
	NextAttemptAt time.Time `json:"next_attempt_at"`        // 最早可领取时间（退避/换道/新建）
	LastError     string    `json:"last_error"`             // 最近一次失败或延期的原因
	BlockReason   string    `json:"block_reason,omitempty"` // 仅 ListJobs 返回时填充的实时诊断
	CreatedAt     time.Time `json:"created_at"`
	UpdatedAt     time.Time `json:"updated_at"`
}

// EnqueueRequest 入队参数。
type EnqueueRequest struct {
	QueueName   string   `json:"queue_name"`
	DedupeKey   string   `json:"dedupe_key"`
	MutexKeys   []string `json:"mutex_keys"`
	Priority    int      `json:"priority"`
	Payload     []byte   `json:"payload"`
	MaxAttempts int      `json:"max_attempts"`
}

// JobFilter 任务列表过滤条件。Limit<=0 用默认值，超过上限按上限截断。
type JobFilter struct {
	ActiveOnly bool
	QueueName  string    // 空表示所有队列
	Status     JobStatus // 空表示所有状态
	Limit      int
	Offset     int
}

const (
	DefaultJobPageLimit = 100
	MaxJobPageLimit     = 1000
)

// JobPage 任务列表的一页结果，Total 为过滤后的总数。
type JobPage struct {
	Jobs   []Job
	Total  int
	Limit  int
	Offset int
}

// Store 队列存储契约。所有方法都必须并发安全。
type Store interface {
	// --- 队列生命周期 ---
	UpsertQueue(ctx context.Context, cfg QueueConfig) error
	SetQueuePaused(ctx context.Context, name string, paused bool) error
	PurgeQueue(ctx context.Context, name string) (int, error)
	DeleteQueue(ctx context.Context, name string, force bool) error
	ListQueues(ctx context.Context) ([]QueueStats, error)
	ListJobs(ctx context.Context, f JobFilter) (JobPage, error)

	// --- 任务流转与租约守卫 ---
	Enqueue(ctx context.Context, req EnqueueRequest) (*Job, error)
	Claim(ctx context.Context, queueName string) (*Job, error)
	Heartbeat(ctx context.Context, jobID int64, leaseToken string) error
	Complete(ctx context.Context, jobID int64, leaseToken string) error
	Fail(ctx context.Context, jobID int64, leaseToken string, backoff time.Duration, errMsg string) error
	Defer(ctx context.Context, jobID int64, leaseToken string, delay time.Duration, reason string) error
	Transfer(ctx context.Context, jobID int64, leaseToken string, targetQueue string) error

	// Retry 把死信任务重新放回等待队列（人工介入用）。
	Retry(ctx context.Context, jobID int64) error

	// --- 后台维护 ---
	ReapExpiredLeases(ctx context.Context) (int, error)
	PruneFinished(ctx context.Context, before time.Time) (int, error)
}

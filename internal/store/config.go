package store

import (
	"fmt"
	"strings"
	"time"
)

const (
	DefaultMaxRunning  = 4
	DefaultCapacity    = 2000
	DefaultLease       = 60 * time.Second
	MinLease           = 100 * time.Millisecond
	MaxLease           = 24 * time.Hour
	MaxQueueNameLen    = 128
	MaxDedupeKeyLen    = 512
	MaxAttemptsLimit   = 100
	DefaultMaxAttempts = 3
	maxMutexKeys       = 32
)

// Normalize 补齐缺省值并校验队列配置。
//
// existing == nil 表示新建：未填字段用默认值补齐，方便调用方只写关心的参数；
// existing != nil 表示热更新：除 Paused 外必须完整给出，避免零值把线上配置冲掉，
// 而 Paused 一律沿用现有值——暂停/恢复请走 SetQueuePaused，不会被改配置顺手覆盖。
func (c *QueueConfig) Normalize(existing *QueueConfig) error {
	c.Name = strings.TrimSpace(c.Name)
	if c.Name == "" {
		return fmt.Errorf("%w: name is required", ErrInvalidConfig)
	}
	if len(c.Name) > MaxQueueNameLen {
		return fmt.Errorf("%w: name longer than %d bytes", ErrInvalidConfig, MaxQueueNameLen)
	}

	if existing == nil {
		if c.MaxRunning <= 0 {
			c.MaxRunning = DefaultMaxRunning
		}
		if c.Capacity <= 0 {
			c.Capacity = DefaultCapacity
		}
		if c.LeaseMS <= 0 {
			c.LeaseMS = int(DefaultLease / time.Millisecond)
		}
		c.Paused = false
	} else {
		if c.MaxRunning <= 0 || c.Capacity <= 0 || c.LeaseMS <= 0 {
			return fmt.Errorf("%w: max_running/capacity/lease_ms must all be set when updating", ErrInvalidConfig)
		}
		c.Paused = existing.Paused
	}

	if c.MaxRunning < 1 {
		return fmt.Errorf("%w: max_running must be >= 1", ErrInvalidConfig)
	}
	if c.Capacity < 1 {
		return fmt.Errorf("%w: capacity must be >= 1", ErrInvalidConfig)
	}
	if ms := time.Duration(c.LeaseMS) * time.Millisecond; ms < MinLease || ms > MaxLease {
		return fmt.Errorf("%w: lease_ms must be within [%d, %d]", ErrInvalidConfig, MinLease/time.Millisecond, MaxLease/time.Millisecond)
	}
	// 保底槽位必须少于总并发，否则低优任务永远没有槽位可用（永久饥饿）。
	if c.ReserveSlots < 0 || c.ReserveSlots >= c.MaxRunning {
		return fmt.Errorf("%w: reserve_slots must be within [0, max_running-1]", ErrInvalidConfig)
	}
	return nil
}

// Normalize 校验并规范化入队参数。
func (r *EnqueueRequest) Normalize() error {
	r.QueueName = strings.TrimSpace(r.QueueName)
	if r.QueueName == "" {
		return fmt.Errorf("%w: queue_name is required", ErrInvalidRequest)
	}
	r.DedupeKey = strings.TrimSpace(r.DedupeKey)
	if len(r.DedupeKey) > MaxDedupeKeyLen {
		return fmt.Errorf("%w: dedupe_key longer than %d bytes", ErrInvalidRequest, MaxDedupeKeyLen)
	}
	keys := make([]string, 0, len(r.MutexKeys))
	seen := make(map[string]struct{}, len(r.MutexKeys))
	for _, k := range r.MutexKeys {
		k = strings.TrimSpace(k)
		if k == "" {
			continue
		}
		if _, dup := seen[k]; dup {
			continue
		}
		seen[k] = struct{}{}
		keys = append(keys, k)
	}
	if len(keys) > maxMutexKeys {
		return fmt.Errorf("%w: too many mutex_keys (max %d)", ErrInvalidRequest, maxMutexKeys)
	}
	r.MutexKeys = keys
	if r.MaxAttempts <= 0 {
		r.MaxAttempts = DefaultMaxAttempts
	}
	if r.MaxAttempts > MaxAttemptsLimit {
		return fmt.Errorf("%w: max_attempts must be <= %d", ErrInvalidRequest, MaxAttemptsLimit)
	}
	return nil
}

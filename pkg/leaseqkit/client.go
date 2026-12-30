// Package leaseqkit provides a standard-library HTTP client for leaseqd.
package leaseqkit

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"time"
)

var (
	ErrLeaseInvalid    = errors.New("lease token invalid or expired")
	ErrQueueFull       = errors.New("queue capacity full")
	ErrDedupeConflict  = errors.New("dedupe conflict in target queue")
	ErrQueueBusy       = errors.New("queue busy")
	ErrInvalidRequest  = errors.New("invalid request")
	ErrPayloadTooLarge = errors.New("payload too large")
	ErrInternal        = errors.New("internal error")
	ErrNotFound        = errors.New("queue or job not found")
)

type QueueConfig struct {
	Name         string `json:"name,omitempty"`
	MaxRunning   int    `json:"max_running"`
	Capacity     int    `json:"capacity"`
	LeaseMS      int    `json:"lease_ms"`
	ReserveSlots int    `json:"reserve_slots"`
	Paused       bool   `json:"paused"`
}

type EnqueueRequest struct {
	QueueName   string          `json:"queue_name"`
	DedupeKey   string          `json:"dedupe_key"`
	MutexKeys   []string        `json:"mutex_keys"`
	Priority    int             `json:"priority"`
	Payload     json.RawMessage `json:"payload"`
	MaxAttempts int             `json:"max_attempts"`
}

type Job struct {
	ID            int64           `json:"id"`
	QueueName     string          `json:"queue_name"`
	DedupeKey     string          `json:"dedupe_key"`
	MutexKeys     []string        `json:"mutex_keys"`
	Priority      int             `json:"priority"`
	Status        string          `json:"status"`
	Payload       json.RawMessage `json:"payload"`
	PriorAttempts int             `json:"prior_attempts,omitempty"`
	Attempts      int             `json:"attempts"`
	MaxAttempts   int             `json:"max_attempts"`
	LeaseToken    string          `json:"lease_token"`
	LeaseUntil    time.Time       `json:"lease_until"`
	LastError     string          `json:"last_error"`
}

type QueueStat struct {
	Config          QueueConfig `json:"config"`
	Queued          int         `json:"queued"`
	Running         int         `json:"running"`
	RetryWait       int         `json:"retry_wait"`
	WaitingTransfer int         `json:"waiting_transfer"`
	Succeeded       int         `json:"succeeded"`
	Dead            int         `json:"dead"`
}

type Client struct {
	baseURL string
	httpCli *http.Client
}

type Option func(*http.Transport)

// WithIdleConns sets both idle connection limits. Nonpositive values are ignored.
func WithIdleConns(n int) Option {
	return func(t *http.Transport) {
		if n > 0 {
			t.MaxIdleConns = n
			t.MaxIdleConnsPerHost = n
		}
	}
}

func New(baseURL string, timeout time.Duration, opts ...Option) *Client {
	u := strings.TrimRight(strings.TrimSpace(baseURL), "/")
	if u == "" {
		u = "http://127.0.0.1:18500"
	}
	if timeout <= 0 {
		timeout = 10 * time.Second
	}
	tr := &http.Transport{MaxIdleConns: 32, MaxIdleConnsPerHost: 32, IdleConnTimeout: 60 * time.Second}
	for _, opt := range opts {
		if opt != nil {
			opt(tr)
		}
	}
	return &Client{baseURL: u, httpCli: &http.Client{Timeout: timeout, Transport: tr,
		CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse },
	}}
}

func (c *Client) UpsertQueue(ctx context.Context, cfg QueueConfig) error {
	return c.doJSON(ctx, http.MethodPut, "/api/v1/queues/"+url.PathEscape(cfg.Name), cfg, nil)
}

func (c *Client) ListQueues(ctx context.Context) ([]QueueStat, error) {
	var resp struct {
		Queues []QueueStat `json:"queues"`
	}
	if err := c.doJSON(ctx, http.MethodGet, "/api/v1/queues", nil, &resp); err != nil {
		return nil, err
	}
	return resp.Queues, nil
}

func (c *Client) Enqueue(ctx context.Context, req EnqueueRequest) (*Job, error) {
	var job Job
	if err := c.doJSON(ctx, http.MethodPost, "/api/v1/jobs", req, &job); err != nil {
		return nil, err
	}
	return &job, nil
}

func (c *Client) Claim(ctx context.Context, queueName string) (*Job, error) {
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, c.baseURL+"/api/v1/queues/"+url.PathEscape(queueName)+"/claim", nil)
	if err != nil {
		return nil, err
	}
	resp, err := c.httpCli.Do(req)
	if err != nil {
		return nil, err
	}
	defer resp.Body.Close()

	if resp.StatusCode == http.StatusNoContent {
		return nil, nil
	}
	raw, err := readResponse(resp.Body)
	if err != nil {
		return nil, err
	}
	if resp.StatusCode != http.StatusOK {
		return nil, decodeAPIError(resp.StatusCode, raw)
	}
	var job Job
	if err := json.Unmarshal(raw, &job); err != nil {
		return nil, fmt.Errorf("decode claim job: %w", err)
	}
	return &job, nil
}

func (c *Client) Heartbeat(ctx context.Context, jobID int64, leaseToken string) error {
	return c.doJSON(ctx, http.MethodPost, "/api/v1/jobs/"+strconv.FormatInt(jobID, 10)+"/heartbeat", map[string]any{
		"lease_token": leaseToken,
	}, nil)
}

func (c *Client) Complete(ctx context.Context, jobID int64, leaseToken string) error {
	return c.doJSON(ctx, http.MethodPost, "/api/v1/jobs/"+strconv.FormatInt(jobID, 10)+"/complete", map[string]any{
		"lease_token": leaseToken,
	}, nil)
}

func (c *Client) Fail(ctx context.Context, jobID int64, leaseToken string, backoff time.Duration, errMsg string) error {
	return c.doJSON(ctx, http.MethodPost, "/api/v1/jobs/"+strconv.FormatInt(jobID, 10)+"/fail", map[string]any{
		"lease_token": leaseToken,
		"backoff_ms":  backoff.Milliseconds(),
		"error":       errMsg,
	}, nil)
}

func (c *Client) Defer(ctx context.Context, jobID int64, leaseToken string, delay time.Duration, reason string) error {
	return c.doJSON(ctx, http.MethodPost, "/api/v1/jobs/"+strconv.FormatInt(jobID, 10)+"/defer", map[string]any{
		"lease_token": leaseToken,
		"delay_ms":    delay.Milliseconds(),
		"reason":      reason,
	}, nil)
}

func (c *Client) Transfer(ctx context.Context, jobID int64, leaseToken string, targetQueue string) error {
	return c.doJSON(ctx, http.MethodPost, "/api/v1/jobs/"+strconv.FormatInt(jobID, 10)+"/transfer", map[string]any{
		"lease_token":  leaseToken,
		"target_queue": targetQueue,
	}, nil)
}

func (c *Client) doJSON(ctx context.Context, method, path string, body any, out any) error {
	var reader io.Reader
	if body != nil {
		b, err := json.Marshal(body)
		if err != nil {
			return err
		}
		reader = bytes.NewReader(b)
	}
	req, err := http.NewRequestWithContext(ctx, method, c.baseURL+path, reader)
	if err != nil {
		return err
	}
	if body != nil {
		req.Header.Set("Content-Type", "application/json")
	}
	resp, err := c.httpCli.Do(req)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	raw, err := readResponse(resp.Body)
	if err != nil {
		return err
	}
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		return decodeAPIError(resp.StatusCode, raw)
	}
	if out != nil {
		return json.Unmarshal(raw, out)
	}
	return nil
}

const maxResponseBytes = 2 << 20

func readResponse(r io.Reader) ([]byte, error) {
	raw, err := io.ReadAll(io.LimitReader(r, maxResponseBytes+1))
	if len(raw) > maxResponseBytes {
		return nil, errors.New("leaseq response exceeds 2 MiB")
	}
	return raw, err
}

// APIError preserves the HTTP status and machine-readable service code.
type APIError struct {
	Status  int    `json:"-"`
	Code    string `json:"code"`
	Message string `json:"error"`
}

func (e *APIError) Error() string {
	return fmt.Sprintf("leaseq HTTP %d (%s): %s", e.Status, e.Code, e.Message)
}

func (e *APIError) Unwrap() error {
	if e.Status == http.StatusGone {
		return ErrLeaseInvalid
	}
	switch e.Code {
	case "lease_invalid":
		return ErrLeaseInvalid
	case "queue_full":
		return ErrQueueFull
	case "dedupe_conflict":
		return ErrDedupeConflict
	case "not_found":
		return ErrNotFound
	case "queue_busy":
		return ErrQueueBusy
	case "invalid_json", "invalid_request":
		return ErrInvalidRequest
	case "payload_too_large":
		return ErrPayloadTooLarge
	case "internal_error", "internal":
		return ErrInternal
	}
	return nil
}

func decodeAPIError(status int, raw []byte) error {
	e := &APIError{Status: status}
	if json.Unmarshal(raw, e) != nil || e.Message == "" {
		e.Message = strings.TrimSpace(string(raw))
	}
	return e
}

// ActiveKeys returns a single snapshot. Never infer absence from a truncated page.
func (c *Client) ActiveKeys(ctx context.Context, queue string) ([]string, error) {
	var page struct {
		Keys  []string
		Total *int
	}
	err := c.doJSON(ctx, http.MethodGet, "/api/v1/jobs?active_keys=true&limit=1000&queue="+url.QueryEscape(queue), nil, &page)
	if err != nil {
		return nil, err
	}
	if page.Keys == nil || page.Total == nil || len(page.Keys) != *page.Total {
		return nil, errors.New("incomplete active job snapshot")
	}
	return page.Keys, nil
}

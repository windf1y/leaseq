package api_test

import (
	"bytes"
	"context"
	"encoding/json"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strconv"
	"strings"
	"testing"

	"github.com/windf1y/leaseq/internal/api"
	"github.com/windf1y/leaseq/internal/store"
	"github.com/windf1y/leaseq/internal/store/memstore"
)

type client struct {
	t *testing.T
	*httptest.Server
}

func newClient(t *testing.T) (*client, *memstore.MemoryStore) {
	t.Helper()
	st := memstore.New()
	ts := httptest.NewServer(api.NewServer(st, discardLogger()))
	t.Cleanup(ts.Close)
	return &client{t: t, Server: ts}, st
}

// discardLogger 丢弃日志：测试里大量 4xx 是预期行为，不该刷屏。
func discardLogger() *slog.Logger {
	return slog.New(slog.NewTextHandler(io.Discard, nil))
}

func (c *client) request(method, path string, body any) (int, []byte) {
	c.t.Helper()
	var reader io.Reader
	switch v := body.(type) {
	case nil:
	case string:
		reader = strings.NewReader(v)
	default:
		raw, err := json.Marshal(v)
		if err != nil {
			c.t.Fatalf("marshal body: %v", err)
		}
		reader = bytes.NewReader(raw)
	}
	req, err := http.NewRequest(method, c.URL+path, reader)
	if err != nil {
		c.t.Fatalf("new request: %v", err)
	}
	req.Header.Set("Content-Type", "application/json")
	res, err := c.Client().Do(req)
	if err != nil {
		c.t.Fatalf("%s %s: %v", method, path, err)
	}
	defer res.Body.Close()
	raw, _ := io.ReadAll(res.Body)
	return res.StatusCode, raw
}

func (c *client) createQueue(name string, cfg map[string]any) {
	c.t.Helper()
	code, body := c.request(http.MethodPut, "/api/v1/queues/"+name, cfg)
	if code != http.StatusOK {
		c.t.Fatalf("create queue %s: %d %s", name, code, body)
	}
}

func decode[T any](t *testing.T, raw []byte) T {
	t.Helper()
	var v T
	if err := json.Unmarshal(raw, &v); err != nil {
		t.Fatalf("decode %s: %v", raw, err)
	}
	return v
}

type errorBody struct {
	Code  string `json:"code"`
	Error string `json:"error"`
}

func errorCode(t *testing.T, raw []byte) string {
	t.Helper()
	return decode[errorBody](t, raw).Code
}

type queueList struct {
	Queues []store.QueueStats `json:"queues"`
}

type jobPage struct {
	Jobs   []jobJSON `json:"jobs"`
	Total  int       `json:"total"`
	Limit  int       `json:"limit"`
	Offset int       `json:"offset"`
}

type jobJSON struct {
	ID          int64           `json:"id"`
	QueueName   string          `json:"queue_name"`
	DedupeKey   string          `json:"dedupe_key"`
	MutexKeys   []string        `json:"mutex_keys"`
	Status      string          `json:"status"`
	Payload     json.RawMessage `json:"payload"`
	Attempts    int             `json:"attempts"`
	MaxAttempts int             `json:"max_attempts"`
	LeaseToken  string          `json:"lease_token"`
	BlockReason string          `json:"block_reason"`
}

func TestConsoleAndFallbackRoutes(t *testing.T) {
	c, _ := newClient(t)

	code, body := c.request(http.MethodGet, "/", nil)
	if code != http.StatusOK || !strings.Contains(string(body), "LeaseQ") {
		t.Fatalf("console: %d %.60s", code, body)
	}
	for _, path := range []string{"/api/v1/unknown", "/favicon.ico"} {
		code, body = c.request(http.MethodGet, path, nil)
		if code != http.StatusNotFound {
			t.Fatalf("%s: want 404, got %d", path, code)
		}
		if got := errorCode(t, body); got != "not_found" {
			t.Fatalf("%s: want code not_found, got %q", path, got)
		}
	}
}

func TestQueueLifecycleHTTP(t *testing.T) {
	c, _ := newClient(t)

	// 新建：缺省字段由服务端补齐
	c.createQueue("crawl.http", map[string]any{"max_running": 3})
	_, body := c.request(http.MethodGet, "/api/v1/queues", nil)
	queues := decode[queueList](t, body).Queues
	if len(queues) != 1 || queues[0].Config.Name != "crawl.http" || queues[0].Config.MaxRunning != 3 {
		t.Fatalf("unexpected queues: %+v", queues)
	}

	// 非法配置：保底槽位 >= 总并发
	code, body := c.request(http.MethodPut, "/api/v1/queues/bad", map[string]any{
		"max_running": 2, "capacity": 10, "lease_ms": 1000, "reserve_slots": 2,
	})
	if code != http.StatusBadRequest || errorCode(t, body) != "invalid_request" {
		t.Fatalf("invalid config: %d %s", code, body)
	}
	// 更新必须给全参数
	code, body = c.request(http.MethodPut, "/api/v1/queues/crawl.http", map[string]any{"max_running": 8})
	if code != http.StatusBadRequest {
		t.Fatalf("partial update: %d %s", code, body)
	}

	// 暂停 / 恢复
	if code, _ := c.request(http.MethodPost, "/api/v1/queues/crawl.http/pause", nil); code != http.StatusOK {
		t.Fatalf("pause: %d", code)
	}
	_, body = c.request(http.MethodGet, "/api/v1/queues", nil)
	if !decode[queueList](t, body).Queues[0].Config.Paused {
		t.Fatal("queue should be paused")
	}
	if code, _ := c.request(http.MethodPost, "/api/v1/queues/crawl.http/resume", nil); code != http.StatusOK {
		t.Fatalf("resume: %d", code)
	}

	// 清空 / 删除 / 再删除
	if code, _ := c.request(http.MethodPost, "/api/v1/queues/crawl.http/purge", nil); code != http.StatusOK {
		t.Fatalf("purge: %d", code)
	}
	if code, _ := c.request(http.MethodDelete, "/api/v1/queues/crawl.http", nil); code != http.StatusOK {
		t.Fatalf("delete: %d", code)
	}
	code, body = c.request(http.MethodDelete, "/api/v1/queues/crawl.http", nil)
	if code != http.StatusNotFound || errorCode(t, body) != "not_found" {
		t.Fatalf("delete twice: %d %s", code, body)
	}
}

func TestJobFlowHTTP(t *testing.T) {
	c, _ := newClient(t)
	c.createQueue("q", map[string]any{"max_running": 2, "capacity": 10, "lease_ms": 60000})

	enqueue := map[string]any{
		"queue_name":   "q",
		"dedupe_key":   "page:1",
		"mutex_keys":   []string{"site:apnews"},
		"priority":     3,
		"max_attempts": 2,
		"payload":      map[string]any{"url": "https://apnews.com/hub/world", "depth": 2},
	}
	code, body := c.request(http.MethodPost, "/api/v1/jobs", enqueue)
	if code != http.StatusCreated {
		t.Fatalf("enqueue: %d %s", code, body)
	}
	created := decode[jobJSON](t, body)
	if created.ID == 0 || created.Status != string(store.StatusQueued) || created.MaxAttempts != 2 {
		t.Fatalf("unexpected job: %+v", created)
	}
	// payload 是原样 JSON 对象，不是 base64 字符串
	if string(created.Payload) != `{"depth":2,"url":"https://apnews.com/hub/world"}` {
		t.Fatalf("payload not passed through: %s", created.Payload)
	}

	// 同键去重
	code, body = c.request(http.MethodPost, "/api/v1/jobs", enqueue)
	if code != http.StatusCreated || decode[jobJSON](t, body).ID != created.ID {
		t.Fatalf("dedupe: %d %s", code, body)
	}

	// 列表：一页 + 总数 + 诊断字段
	_, body = c.request(http.MethodGet, "/api/v1/jobs?queue=q", nil)
	page := decode[jobPage](t, body)
	if page.Total != 1 || len(page.Jobs) != 1 || page.Jobs[0].BlockReason == "" {
		t.Fatalf("list jobs: %+v", page)
	}

	// 领取
	code, body = c.request(http.MethodPost, "/api/v1/queues/q/claim", nil)
	if code != http.StatusOK {
		t.Fatalf("claim: %d %s", code, body)
	}
	claimed := decode[jobJSON](t, body)
	if claimed.LeaseToken == "" || claimed.Status != string(store.StatusRunning) {
		t.Fatalf("claim result: %+v", claimed)
	}
	// 槽位/互斥占满时返回 204
	if code, _ := c.request(http.MethodPost, "/api/v1/queues/q/claim", nil); code != http.StatusNoContent {
		t.Fatalf("second claim: want 204, got %d", code)
	}

	// 错误令牌被 fencing 拒绝
	code, body = c.request(http.MethodPost, "/api/v1/jobs/1/complete", map[string]any{"lease_token": "bogus"})
	if code != http.StatusConflict || errorCode(t, body) != "lease_invalid" {
		t.Fatalf("stale token: %d %s", code, body)
	}
	// 续租 + 完工
	if code, body := c.request(http.MethodPost, "/api/v1/jobs/1/heartbeat", map[string]any{"lease_token": claimed.LeaseToken}); code != http.StatusOK {
		t.Fatalf("heartbeat: %d %s", code, body)
	}
	if code, body := c.request(http.MethodPost, "/api/v1/jobs/1/complete", map[string]any{"lease_token": claimed.LeaseToken}); code != http.StatusOK {
		t.Fatalf("complete: %d %s", code, body)
	}
	_, body = c.request(http.MethodGet, "/api/v1/jobs?queue=q&status=succeeded", nil)
	if page := decode[jobPage](t, body); page.Total != 1 {
		t.Fatalf("succeeded count: %+v", page)
	}
}

func TestListJobsPagingAndValidation(t *testing.T) {
	c, _ := newClient(t)
	c.createQueue("q", map[string]any{"max_running": 4, "capacity": 100, "lease_ms": 60000})
	for i := 0; i < 25; i++ {
		code, body := c.request(http.MethodPost, "/api/v1/jobs", map[string]any{
			"queue_name": "q",
			"dedupe_key": "k" + string(rune('a'+i)),
			"priority":   i % 3,
		})
		if code != http.StatusCreated {
			t.Fatalf("enqueue %d: %d %s", i, code, body)
		}
	}

	_, body := c.request(http.MethodGet, "/api/v1/jobs?queue=q&limit=10", nil)
	page := decode[jobPage](t, body)
	if page.Total != 25 || len(page.Jobs) != 10 || page.Limit != 10 {
		t.Fatalf("page 1: %+v", page)
	}
	_, body = c.request(http.MethodGet, "/api/v1/jobs?queue=q&limit=10&offset=20", nil)
	if page = decode[jobPage](t, body); page.Total != 25 || len(page.Jobs) != 5 || page.Offset != 20 {
		t.Fatalf("page 3: %+v", page)
	}
	// 超上限的 limit 被截断
	_, body = c.request(http.MethodGet, "/api/v1/jobs?queue=q&limit=99999", nil)
	if page = decode[jobPage](t, body); page.Limit != store.MaxJobPageLimit {
		t.Fatalf("limit not clamped: %+v", page)
	}

	// 非法过滤参数
	for _, q := range []string{"status=weird", "limit=abc", "offset=x"} {
		code, body := c.request(http.MethodGet, "/api/v1/jobs?"+q, nil)
		if code != http.StatusBadRequest || errorCode(t, body) != "invalid_request" {
			t.Fatalf("%s: %d %s", q, code, body)
		}
	}
	code, body := c.request(http.MethodGet, "/api/v1/jobs?queue=missing", nil)
	if code != http.StatusNotFound || errorCode(t, body) != "not_found" {
		t.Fatalf("unknown queue: %d %s", code, body)
	}
}

func TestEnqueueValidationHTTP(t *testing.T) {
	c, _ := newClient(t)
	c.createQueue("q", map[string]any{"max_running": 2, "capacity": 3, "lease_ms": 60000})

	// 非法 JSON
	code, body := c.request(http.MethodPost, "/api/v1/jobs", "{not json")
	if code != http.StatusBadRequest || errorCode(t, body) != "invalid_json" {
		t.Fatalf("bad json: %d %s", code, body)
	}
	// 未知队列
	code, body = c.request(http.MethodPost, "/api/v1/jobs", map[string]any{"queue_name": "nope"})
	if code != http.StatusNotFound {
		t.Fatalf("unknown queue: %d %s", code, body)
	}
	// 尝试次数超限
	code, body = c.request(http.MethodPost, "/api/v1/jobs", map[string]any{"queue_name": "q", "max_attempts": 999})
	if code != http.StatusBadRequest {
		t.Fatalf("max_attempts: %d %s", code, body)
	}
	// 容量上限
	for i := 0; i < 3; i++ {
		if code, body := c.request(http.MethodPost, "/api/v1/jobs", map[string]any{"queue_name": "q", "dedupe_key": "c" + string(rune('a'+i))}); code != http.StatusCreated {
			t.Fatalf("fill capacity: %d %s", code, body)
		}
	}
	code, body = c.request(http.MethodPost, "/api/v1/jobs", map[string]any{"queue_name": "q", "dedupe_key": "overflow"})
	if code != http.StatusConflict || errorCode(t, body) != "queue_full" {
		t.Fatalf("queue full: %d %s", code, body)
	}
	// 超大请求体
	huge := map[string]any{"queue_name": "q", "payload": strings.Repeat("x", 3<<20)}
	code, body = c.request(http.MethodPost, "/api/v1/jobs", huge)
	if code != http.StatusRequestEntityTooLarge || errorCode(t, body) != "payload_too_large" {
		t.Fatalf("oversized body: %d %s", code, body)
	}
}

func TestPausedQueueClaimAndTransferHTTP(t *testing.T) {
	c, _ := newClient(t)
	c.createQueue("http", map[string]any{"max_running": 2, "capacity": 10, "lease_ms": 60000})
	c.createQueue("browser", map[string]any{"max_running": 1, "capacity": 10, "lease_ms": 90000})

	code, body := c.request(http.MethodPost, "/api/v1/jobs", map[string]any{
		"queue_name": "http", "dedupe_key": "j1", "mutex_keys": []string{"site:x"},
	})
	if code != http.StatusCreated {
		t.Fatalf("enqueue: %d %s", code, body)
	}
	// 暂停后不派单
	if code, _ := c.request(http.MethodPost, "/api/v1/queues/http/pause", nil); code != http.StatusOK {
		t.Fatal("pause failed")
	}
	if code, _ := c.request(http.MethodPost, "/api/v1/queues/http/claim", nil); code != http.StatusNoContent {
		t.Fatalf("paused claim: want 204, got %d", code)
	}
	if code, _ := c.request(http.MethodPost, "/api/v1/queues/http/resume", nil); code != http.StatusOK {
		t.Fatal("resume failed")
	}
	code, body = c.request(http.MethodPost, "/api/v1/queues/http/claim", nil)
	if code != http.StatusOK {
		t.Fatalf("claim: %d %s", code, body)
	}
	claimed := decode[jobJSON](t, body)

	// 换道：转到 browser，等 browser worker 领取
	code, body = c.request(http.MethodPost, "/api/v1/jobs/"+strconv.FormatInt(claimed.ID, 10)+"/transfer", map[string]any{
		"lease_token": claimed.LeaseToken, "target_queue": "browser",
	})
	if code != http.StatusOK {
		t.Fatalf("transfer: %d %s", code, body)
	}
	_, body = c.request(http.MethodGet, "/api/v1/jobs?queue=browser", nil)
	page := decode[jobPage](t, body)
	if page.Total != 1 || page.Jobs[0].Status != string(store.StatusWaitingTransfer) {
		t.Fatalf("transferred job: %+v", page)
	}
	// 同队列换道非法
	code, body = c.request(http.MethodPost, "/api/v1/queues/browser/claim", nil)
	if code != http.StatusOK {
		t.Fatalf("browser claim: %d %s", code, body)
	}
	browserJob := decode[jobJSON](t, body)
	code, body = c.request(http.MethodPost, "/api/v1/jobs/"+strconv.FormatInt(browserJob.ID, 10)+"/transfer", map[string]any{
		"lease_token": browserJob.LeaseToken, "target_queue": "browser",
	})
	if code != http.StatusBadRequest {
		t.Fatalf("same-queue transfer: %d %s", code, body)
	}
	// 延期
	code, body = c.request(http.MethodPost, "/api/v1/jobs/"+strconv.FormatInt(browserJob.ID, 10)+"/defer", map[string]any{
		"lease_token": browserJob.LeaseToken, "delay_ms": 50, "reason": "downstream busy",
	})
	if code != http.StatusOK {
		t.Fatalf("defer: %d %s", code, body)
	}
	_, body = c.request(http.MethodGet, "/api/v1/jobs?queue=browser", nil)
	if page := decode[jobPage](t, body); page.Jobs[0].Status != string(store.StatusRetryWait) {
		t.Fatalf("deferred job: %+v", page.Jobs[0])
	}
}

func TestActiveKeySnapshot(t *testing.T) {
	st := memstore.New()
	ctx := context.Background()
	if err := st.UpsertQueue(ctx, store.QueueConfig{Name: "jobs", MaxRunning: 1, Capacity: 10, LeaseMS: 30000}); err != nil {
		t.Fatal(err)
	}
	for _, key := range []string{"finished", "pending"} {
		if _, err := st.Enqueue(ctx, store.EnqueueRequest{QueueName: "jobs", DedupeKey: key}); err != nil {
			t.Fatal(err)
		}
	}
	j, err := st.Claim(ctx, "jobs")
	if err != nil {
		t.Fatal(err)
	}
	if err := st.Complete(ctx, j.ID, j.LeaseToken); err != nil {
		t.Fatal(err)
	}
	w := httptest.NewRecorder()
	api.NewServer(st, discardLogger()).ServeHTTP(w, httptest.NewRequest("GET", "/api/v1/jobs?queue=jobs&active_keys=true", nil))
	var page struct {
		Keys  []string
		Total int
	}
	if json.Unmarshal(w.Body.Bytes(), &page) != nil || page.Total != 1 || len(page.Keys) != 1 || page.Keys[0] != "pending" {
		t.Fatal(w.Body.String())
	}
}

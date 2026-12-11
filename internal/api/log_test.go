package api_test

import (
	"bytes"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"

	"github.com/windf1y/leaseq/internal/api"
	"github.com/windf1y/leaseq/internal/store/memstore"
)

// syncBuffer 承接 handler 的写入，断言时读快照。
type syncBuffer struct {
	mu  sync.Mutex
	buf bytes.Buffer
}

func (b *syncBuffer) Write(p []byte) (int, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.Write(p)
}

func (b *syncBuffer) String() string {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.String()
}

func loggedServer(t *testing.T, level slog.Level) (*httptest.Server, *syncBuffer) {
	t.Helper()
	out := &syncBuffer{}
	logger := slog.New(slog.NewTextHandler(out, &slog.HandlerOptions{Level: level}))
	ts := httptest.NewServer(api.NewServer(memstore.New(), logger))
	t.Cleanup(ts.Close)
	return ts, out
}

func sendJSON(t *testing.T, ts *httptest.Server, method, path, body string) int {
	t.Helper()
	var reader io.Reader
	if body != "" {
		reader = strings.NewReader(body)
	}
	req, err := http.NewRequest(method, ts.URL+path, reader)
	if err != nil {
		t.Fatalf("new request: %v", err)
	}
	req.Header.Set("Content-Type", "application/json")
	res, err := ts.Client().Do(req)
	if err != nil {
		t.Fatalf("%s %s: %v", method, path, err)
	}
	defer res.Body.Close()
	_, _ = io.Copy(io.Discard, res.Body)
	return res.StatusCode
}

// 访问日志：debug 级别下每个请求一行，并回显 request id。
func TestAccessLogDebug(t *testing.T) {
	ts, out := loggedServer(t, slog.LevelDebug)

	req, err := http.NewRequest(http.MethodGet, ts.URL+"/no/such/route", nil)
	if err != nil {
		t.Fatalf("new request: %v", err)
	}
	req.Header.Set("X-Request-Id", "trace-42")
	res, err := ts.Client().Do(req)
	if err != nil {
		t.Fatalf("do: %v", err)
	}
	res.Body.Close()

	if got := res.Header.Get("X-Request-Id"); got != "trace-42" {
		t.Fatalf("X-Request-Id 回显 = %q，期望沿用调用方的 trace-42", got)
	}
	logs := out.String()
	for _, want := range []string{"level=DEBUG", "method=GET", "path=/no/such/route", "status=404", "request_id=trace-42"} {
		if !strings.Contains(logs, want) {
			t.Fatalf("日志缺少 %q：\n%s", want, logs)
		}
	}
}

// 默认 info 级别：成功请求不打印，4xx 记 WARN，破坏性操作留痕。
func TestAccessLogLevelsAndAudit(t *testing.T) {
	ts, out := loggedServer(t, slog.LevelInfo)

	if code := sendJSON(t, ts, http.MethodPut, "/api/v1/queues/q", `{"max_running":1,"capacity":1,"lease_ms":60000}`); code != http.StatusOK {
		t.Fatalf("创建队列: %d", code)
	}
	if code := sendJSON(t, ts, http.MethodPost, "/api/v1/jobs", `{"queue_name":"q","dedupe_key":"a"}`); code != http.StatusCreated {
		t.Fatalf("入队: %d", code)
	}
	if code := sendJSON(t, ts, http.MethodPost, "/api/v1/jobs", `{"queue_name":"q","dedupe_key":"b"}`); code != http.StatusConflict {
		t.Fatalf("容量满应返回 409，实际 %d", code)
	}
	if code := sendJSON(t, ts, http.MethodPost, "/api/v1/queues/q/purge", ""); code != http.StatusOK {
		t.Fatalf("清空队列: %d", code)
	}

	logs := out.String()
	if strings.Contains(logs, "status=201") {
		t.Fatalf("成功请求属于 debug，不该在 info 级别出现：\n%s", logs)
	}
	if !strings.Contains(logs, "level=WARN") || !strings.Contains(logs, "status=409") {
		t.Fatalf("409 应记 WARN：\n%s", logs)
	}
	if !strings.Contains(logs, "purged=1") {
		t.Fatalf("清空队列应留审计日志：\n%s", logs)
	}
}

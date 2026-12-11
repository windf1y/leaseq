package api_test

import (
	"net/http"
	"strconv"
	"testing"

	"github.com/windf1y/leaseq/internal/store"
)

func TestRetryDeadJobHTTP(t *testing.T) {
	c, _ := newClient(t)
	c.createQueue("q", map[string]any{"max_running": 1, "capacity": 5, "lease_ms": 60000})

	code, body := c.request(http.MethodPost, "/api/v1/jobs", map[string]any{
		"queue_name": "q", "dedupe_key": "k", "max_attempts": 1,
	})
	if code != http.StatusCreated {
		t.Fatalf("enqueue: %d %s", code, body)
	}
	job := decode[jobJSON](t, body)
	code, body = c.request(http.MethodPost, "/api/v1/queues/q/claim", nil)
	if code != http.StatusOK {
		t.Fatalf("claim: %d %s", code, body)
	}
	claimed := decode[jobJSON](t, body)

	code, body = c.request(http.MethodPost, "/api/v1/jobs/"+strconv.FormatInt(job.ID, 10)+"/fail", map[string]any{
		"lease_token": claimed.LeaseToken, "error": "permanent",
	})
	if code != http.StatusOK {
		t.Fatalf("fail: %d %s", code, body)
	}
	_, body = c.request(http.MethodGet, "/api/v1/jobs?queue=q&status=dead", nil)
	if page := decode[jobPage](t, body); page.Total != 1 {
		t.Fatalf("dead job: %+v", page)
	}

	code, body = c.request(http.MethodPost, "/api/v1/jobs/"+strconv.FormatInt(job.ID, 10)+"/retry", nil)
	if code != http.StatusOK {
		t.Fatalf("retry: %d %s", code, body)
	}
	_, body = c.request(http.MethodGet, "/api/v1/jobs?queue=q", nil)
	page := decode[jobPage](t, body)
	if len(page.Jobs) != 1 || page.Jobs[0].Status != string(store.StatusQueued) || page.Jobs[0].Attempts != 0 {
		t.Fatalf("retried job: %+v", page.Jobs)
	}
	// 非死信再次重试 -> 400
	code, body = c.request(http.MethodPost, "/api/v1/jobs/"+strconv.FormatInt(job.ID, 10)+"/retry", nil)
	if code != http.StatusBadRequest || errorCode(t, body) != "invalid_request" {
		t.Fatalf("retry queued: %d %s", code, body)
	}
	// 非法 ID
	if code, _ := c.request(http.MethodPost, "/api/v1/jobs/abc/retry", nil); code != http.StatusBadRequest {
		t.Fatalf("bad id: %d", code)
	}
}

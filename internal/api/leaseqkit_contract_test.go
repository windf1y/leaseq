package api_test

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/windf1y/leaseq/internal/api"
	"github.com/windf1y/leaseq/internal/store"
	"github.com/windf1y/leaseq/internal/store/memstore"
	kit "github.com/windf1y/leaseq/pkg/leaseqkit"
)

func checkKitError(t *testing.T, err, want error, status int, code string) {
	t.Helper()
	var e *kit.APIError
	if !errors.Is(err, want) || !errors.As(err, &e) || e.Status != status || e.Code != code {
		t.Fatalf("want %d %s (%v), got %v", status, code, want, err)
	}
}

func TestLeaseqkitContract(t *testing.T) {
	ts := httptest.NewServer(api.NewServer(memstore.New(), discardLogger()))
	defer ts.Close()
	c := kit.New(ts.URL, 0)
	ctx := context.Background()
	must := func(err error) {
		t.Helper()
		if err != nil {
			t.Fatal(err)
		}
	}
	cfg := kit.QueueConfig{Name: "a", MaxRunning: 1, Capacity: 1, LeaseMS: 30000}
	must(c.UpsertQueue(ctx, cfg))
	stats, err := c.ListQueues(ctx)
	must(err)
	if len(stats) != 1 || stats[0].Config != cfg {
		t.Fatal(stats)
	}
	for _, name := range []string{"b", "conflict"} {
		cfg.Name = name
		must(c.UpsertQueue(ctx, cfg))
	}
	if j, err := c.Claim(ctx, "a"); err != nil || j != nil {
		t.Fatal(j, err)
	}
	_, err = c.Claim(ctx, "missing")
	checkKitError(t, err, kit.ErrNotFound, 404, "not_found")
	req := kit.EnqueueRequest{QueueName: "a", DedupeKey: "key", MutexKeys: []string{"site"}, Priority: 7, Payload: json.RawMessage(`{"n":3}`), MaxAttempts: 3}
	queued, err := c.Enqueue(ctx, req)
	must(err)
	if queued.ID == 0 || queued.Status != "queued" || queued.QueueName != "a" || queued.DedupeKey != "key" || queued.Priority != 7 || queued.MaxAttempts != 3 || len(queued.MutexKeys) != 1 || queued.MutexKeys[0] != "site" || string(queued.Payload) != string(req.Payload) {
		t.Fatal(queued)
	}
	keys, err := c.ActiveKeys(ctx, "a")
	must(err)
	if len(keys) != 1 || keys[0] != "key" {
		t.Fatal(keys)
	}
	req.QueueName = "conflict"
	_, err = c.Enqueue(ctx, req)
	must(err)
	req.DedupeKey = "other"
	_, err = c.Enqueue(ctx, req)
	checkKitError(t, err, kit.ErrQueueFull, 409, "queue_full")
	claim := func(q string) *kit.Job {
		t.Helper()
		j, err := c.Claim(ctx, q)
		must(err)
		if j == nil || j.ID != queued.ID || j.LeaseToken == "" || j.LeaseUntil.IsZero() || j.Status != "running" {
			t.Fatal(j)
		}
		return j
	}
	j := claim("a")
	must(c.Heartbeat(ctx, j.ID, j.LeaseToken))
	checkKitError(t, c.Complete(ctx, j.ID, "wrong"), kit.ErrLeaseInvalid, 409, "lease_invalid")
	checkKitError(t, c.Transfer(ctx, j.ID, j.LeaseToken, "a"), kit.ErrInvalidRequest, 400, "invalid_request")
	checkKitError(t, c.Transfer(ctx, j.ID, j.LeaseToken, "conflict"), kit.ErrDedupeConflict, 409, "dedupe_conflict")
	must(c.Defer(ctx, j.ID, j.LeaseToken, 0, "busy"))
	j = claim("a")
	if j.Attempts != 1 || j.LastError != "busy" {
		t.Fatal(j)
	}
	must(c.Transfer(ctx, j.ID, j.LeaseToken, "b"))
	j = claim("b")
	if j.PriorAttempts != 1 || j.Attempts != 1 || j.QueueName != "b" {
		t.Fatal(j)
	}
	must(c.Complete(ctx, j.ID, j.LeaseToken))
	keys, err = c.ActiveKeys(ctx, "b")
	must(err)
	if len(keys) != 0 {
		t.Fatal(keys)
	}
	j, err = c.Claim(ctx, "conflict")
	must(err)
	if j == nil {
		t.Fatal("missing job")
	}
	must(c.Fail(ctx, j.ID, j.LeaseToken, time.Minute, "retry"))
	stats, err = c.ListQueues(ctx)
	must(err)
	var retry, done int
	for _, q := range stats {
		retry += q.RetryWait
		done += q.Succeeded
	}
	if retry != 1 || done != 1 {
		t.Fatal(stats)
	}
	req.Payload = json.RawMessage(`"` + strings.Repeat("x", 2<<20) + `"`)
	_, err = c.Enqueue(ctx, req)
	checkKitError(t, err, kit.ErrPayloadTooLarge, 413, "payload_too_large")
}

// Queue deletion and storage outages have no normal SDK operation to trigger them.
type failingQueueList struct {
	store.Store
	err error
}

func (s failingQueueList) ListQueues(context.Context) ([]store.QueueStats, error) { return nil, s.err }
func TestLeaseqkitStoreErrors(t *testing.T) {
	for _, tc := range []struct {
		cause, want error
		status      int
		code        string
	}{
		{store.ErrQueueBusy, kit.ErrQueueBusy, 409, "queue_busy"},
		{errors.New("offline"), kit.ErrInternal, 500, "internal_error"},
	} {
		ts := httptest.NewServer(api.NewServer(failingQueueList{memstore.New(), tc.cause}, discardLogger()))
		_, err := kit.New(ts.URL, 0).ListQueues(context.Background())
		ts.Close()
		checkKitError(t, err, tc.want, tc.status, tc.code)
	}
}

// Simulate a truncated request on the wire. The SDK itself only emits valid JSON.
func TestLeaseqkitInvalidJSON(t *testing.T) {
	handler := api.NewServer(memstore.New(), discardLogger())
	ts := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		r.Body = io.NopCloser(strings.NewReader("{"))
		handler.ServeHTTP(w, r)
	}))
	defer ts.Close()
	_, err := kit.New(ts.URL, 0).Enqueue(context.Background(), kit.EnqueueRequest{})
	checkKitError(t, err, kit.ErrInvalidRequest, 400, "invalid_json")
}

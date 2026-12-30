package leaseqkit

import (
	"context"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"
)

func TestOptions(t *testing.T) {
	c := New("", 0)
	tr := c.httpCli.Transport.(*http.Transport)
	if c.baseURL != "http://127.0.0.1:18500" || c.httpCli.Timeout != 10*time.Second || tr.MaxIdleConns != 32 || tr.MaxIdleConnsPerHost != 32 || tr.IdleConnTimeout != 60*time.Second {
		t.Fatal("unexpected defaults")
	}
	c = New(" http://localhost/// ", time.Second, WithIdleConns(128), WithIdleConns(-1))
	tr = c.httpCli.Transport.(*http.Transport)
	if c.baseURL != "http://localhost" || c.httpCli.Timeout != time.Second || tr.MaxIdleConns != 128 || tr.MaxIdleConnsPerHost != 128 {
		t.Fatal("options ignored")
	}
}

func TestActiveKeysRejectsBadResponseWithoutRetry(t *testing.T) {
	for _, body := range []string{`{"keys":["a"],"total":2}`, `{"keys":[]}`, `{"total":0}`, `{`, "", `{"keys":[],"total":0}` + strings.Repeat(" ", 2<<20)} {
		var calls atomic.Int32
		ts := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			calls.Add(1)
			if r.URL.Query().Get("queue") != "a&b" {
				t.Error("bad queue")
			}
			io.WriteString(w, body)
		}))
		_, err := New(ts.URL, 0).ActiveKeys(context.Background(), "a&b")
		ts.Close()
		if err == nil || calls.Load() != 1 {
			t.Fatalf("size %d: %v calls %d", len(body), err, calls.Load())
		}
	}
}

func TestLegacyGoneAndUnknownErrors(t *testing.T) {
	if !errors.Is(decodeAPIError(410, []byte("expired")), ErrLeaseInvalid) {
		t.Fatal("legacy 410")
	}
	err := decodeAPIError(502, []byte("offline"))
	var api *APIError
	if !errors.As(err, &api) || api.Status != 502 || api.Message != "offline" || errors.Unwrap(err) != nil {
		t.Fatal(err)
	}
}

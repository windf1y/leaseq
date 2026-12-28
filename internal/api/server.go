// Package api 把 store.Store 暴露成 HTTP 接口，并内嵌一份单页控制台。
//
// 约定：错误统一为 {"code","error"}（code 供程序判断，error 供人阅读）；
// 写操作成功返回 {"ok":true} 或对象本身；领取不到任务返回 204 而不是错误，
// 客户端可以长期轮询而不必区分"空"和"出错"。
package api

import (
	_ "embed"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"net/url"
	"strconv"
	"sync/atomic"
	"time"

	"github.com/windf1y/leaseq/internal/store"
)

//go:embed ui.html
var uiHTML []byte

// maxBodyBytes 限制单次请求体，避免超大 payload 直接打爆进程内存。
const maxBodyBytes = 2 << 20

type Server struct {
	store  store.Store
	logger *slog.Logger
	mux    *http.ServeMux
}

// NewServer 构造 HTTP 层。logger 传 nil 时用 slog.Default()。
func NewServer(s store.Store, logger *slog.Logger) *Server {
	if logger == nil {
		logger = slog.Default()
	}
	srv := &Server{store: s, logger: logger, mux: http.NewServeMux()}
	srv.routes()
	return srv
}

// ServeHTTP 在最外层记一条访问日志，按状态码定级：
//
//	5xx        error（服务端自己出问题）
//	4xx 非 404 warn （客户端用法不对，如 queue_full / lease_invalid）
//	其余       debug（含 404：浏览器 favicon、客户端探测都会打，不值得默认告警）
//
// 正常流量只有 debug，默认级别下几乎零开销；要看每个请求加 -log-level debug。
func (s *Server) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	reqID := requestID(r)
	w.Header().Set("X-Request-Id", reqID)

	rec := &statusRecorder{ResponseWriter: w, status: http.StatusOK}
	start := time.Now()
	s.mux.ServeHTTP(rec, r)

	level := slog.LevelDebug
	switch {
	case rec.status >= 500:
		level = slog.LevelError
	case rec.status >= 400 && rec.status != http.StatusNotFound:
		level = slog.LevelWarn
	}
	if !s.logger.Enabled(r.Context(), level) {
		return
	}
	s.logger.Log(r.Context(), level, "http",
		"method", r.Method,
		"path", r.URL.Path,
		"status", rec.status,
		"ms", float64(time.Since(start).Microseconds())/1000,
		"request_id", reqID,
	)
}

// statusRecorder 只为拿到处理函数最终写出的状态码。
type statusRecorder struct {
	http.ResponseWriter
	status int
}

func (s *statusRecorder) WriteHeader(code int) {
	s.status = code
	s.ResponseWriter.WriteHeader(code)
}

// Unwrap 让 http.ResponseController 还能取到原始 ResponseWriter。
func (s *statusRecorder) Unwrap() http.ResponseWriter { return s.ResponseWriter }

// reqSeq 在没有外部 request id 时用来生成一个进程内唯一编号。
var reqSeq atomic.Uint64

// requestID 优先沿用调用方传的 X-Request-Id，方便与客户端日志对齐；
// 没有就生成 r<序号>，不回传任何内部信息。
func requestID(r *http.Request) string {
	if id := r.Header.Get("X-Request-Id"); id != "" && len(id) <= 64 {
		return id
	}
	return "r" + strconv.FormatUint(reqSeq.Add(1), 10)
}

func (s *Server) routes() {
	s.mux.HandleFunc("GET /{$}", s.handleUI)

	s.mux.HandleFunc("GET /api/v1/queues", s.handleListQueues)
	s.mux.HandleFunc("PUT /api/v1/queues/{name}", s.handleUpsertQueue)
	s.mux.HandleFunc("POST /api/v1/queues/{name}/pause", s.handleSetPaused(true))
	s.mux.HandleFunc("POST /api/v1/queues/{name}/resume", s.handleSetPaused(false))
	s.mux.HandleFunc("POST /api/v1/queues/{name}/purge", s.handlePurgeQueue)
	s.mux.HandleFunc("DELETE /api/v1/queues/{name}", s.handleDeleteQueue)
	s.mux.HandleFunc("POST /api/v1/queues/{name}/claim", s.handleClaim)

	s.mux.HandleFunc("GET /api/v1/jobs", s.handleListJobs)
	s.mux.HandleFunc("POST /api/v1/jobs", s.handleEnqueue)
	s.mux.HandleFunc("POST /api/v1/jobs/{id}/heartbeat", s.handleHeartbeat)
	s.mux.HandleFunc("POST /api/v1/jobs/{id}/complete", s.handleComplete)
	s.mux.HandleFunc("POST /api/v1/jobs/{id}/fail", s.handleFail)
	s.mux.HandleFunc("POST /api/v1/jobs/{id}/defer", s.handleDefer)
	s.mux.HandleFunc("POST /api/v1/jobs/{id}/transfer", s.handleTransfer)
	s.mux.HandleFunc("POST /api/v1/jobs/{id}/retry", s.handleRetry)

	// 兜底：未匹配的路径统一返回 JSON，而不是把控制台 HTML 当成 404 吐出来。
	s.mux.HandleFunc("/", s.handleNotFound)
}

// ==================== 控制台 ====================

func (s *Server) handleUI(w http.ResponseWriter, _ *http.Request) {
	w.Header().Set("Content-Type", "text/html; charset=utf-8")
	w.Header().Set("Cache-Control", "no-store")
	w.Header().Set("X-Content-Type-Options", "nosniff")
	_, _ = w.Write(uiHTML)
}

func (s *Server) handleNotFound(w http.ResponseWriter, r *http.Request) {
	writeAPIError(w, http.StatusNotFound, "not_found", "no route for "+r.Method+" "+r.URL.Path)
}

// ==================== 队列 ====================

func (s *Server) handleListQueues(w http.ResponseWriter, r *http.Request) {
	stats, err := s.store.ListQueues(r.Context())
	if err != nil {
		writeErr(w, err)
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"queues": stats})
}

func (s *Server) handleUpsertQueue(w http.ResponseWriter, r *http.Request) {
	var cfg store.QueueConfig
	if !readJSON(w, r, &cfg) {
		return
	}
	cfg.Name = r.PathValue("name")
	if err := s.store.UpsertQueue(r.Context(), cfg); err != nil {
		writeErr(w, err)
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"ok": true, "queue": cfg.Name})
}

func (s *Server) handleSetPaused(paused bool) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		name := r.PathValue("name")
		if err := s.store.SetQueuePaused(r.Context(), name, paused); err != nil {
			writeErr(w, err)
			return
		}
		s.logger.Info("队列暂停状态变更", "queue", name, "paused", paused)
		writeJSON(w, http.StatusOK, map[string]any{"ok": true, "paused": paused})
	}
}

func (s *Server) handlePurgeQueue(w http.ResponseWriter, r *http.Request) {
	name := r.PathValue("name")
	purged, err := s.store.PurgeQueue(r.Context(), name)
	if err != nil {
		writeErr(w, err)
		return
	}
	// 破坏性操作留痕：清掉的是还没跑的任务，出问题要能查到是谁、什么时候清的。
	s.logger.Warn("队列被清空", "queue", name, "purged", purged)
	writeJSON(w, http.StatusOK, map[string]any{"ok": true, "purged": purged})
}

func (s *Server) handleDeleteQueue(w http.ResponseWriter, r *http.Request) {
	name := r.PathValue("name")
	force := r.URL.Query().Get("force") == "true"
	if err := s.store.DeleteQueue(r.Context(), name, force); err != nil {
		writeErr(w, err)
		return
	}
	s.logger.Warn("队列被删除", "queue", name, "force", force)
	writeJSON(w, http.StatusOK, map[string]any{"ok": true})
}

// ==================== 任务 ====================

// jobView 在 store.Job 的字段上把 []byte 的 payload 覆写成原样 JSON。
// 同时避免为每个字段手写一份映射（字段增减时不会漏改）。
type jobView struct {
	*store.Job
	Payload json.RawMessage `json:"payload"`
}

func jobViewOf(j *store.Job) jobView {
	payload := json.RawMessage(j.Payload)
	if len(payload) == 0 || !json.Valid(payload) {
		payload = json.RawMessage("{}")
	}
	return jobView{Job: j, Payload: payload}
}

type enqueueHTTPReq struct {
	QueueName   string          `json:"queue_name"`
	DedupeKey   string          `json:"dedupe_key"`
	MutexKeys   []string        `json:"mutex_keys"`
	Priority    int             `json:"priority"`
	Payload     json.RawMessage `json:"payload"`
	MaxAttempts int             `json:"max_attempts"`
}

func (s *Server) handleListJobs(w http.ResponseWriter, r *http.Request) {
	query := r.URL.Query()
	f := store.JobFilter{QueueName: query.Get("queue")}
	f.ActiveOnly = query.Get("active_keys") == "true"
	if raw := query.Get("status"); raw != "" {
		status := store.JobStatus(raw)
		if !status.Valid() {
			writeAPIError(w, http.StatusBadRequest, "invalid_request", "unknown status: "+raw)
			return
		}
		f.Status = status
	}
	limit, err := intParam(query, "limit")
	if err != nil {
		writeAPIError(w, http.StatusBadRequest, "invalid_request", err.Error())
		return
	}
	offset, err := intParam(query, "offset")
	if err != nil {
		writeAPIError(w, http.StatusBadRequest, "invalid_request", err.Error())
		return
	}
	f.Limit, f.Offset = limit, offset

	page, err := s.store.ListJobs(r.Context(), f)
	if err != nil {
		writeErr(w, err)
		return
	}
	if f.ActiveOnly {
		keys := make([]string, 0, len(page.Jobs))
		for _, j := range page.Jobs {
			keys = append(keys, j.DedupeKey)
		}
		writeJSON(w, http.StatusOK, map[string]any{"keys": keys, "total": page.Total})
		return
	}
	jobs := make([]jobView, 0, len(page.Jobs))
	for i := range page.Jobs {
		jobs = append(jobs, jobViewOf(&page.Jobs[i]))
	}
	writeJSON(w, http.StatusOK, map[string]any{
		"jobs":   jobs,
		"total":  page.Total,
		"limit":  page.Limit,
		"offset": page.Offset,
	})
}

func (s *Server) handleEnqueue(w http.ResponseWriter, r *http.Request) {
	var req enqueueHTTPReq
	if !readJSON(w, r, &req) {
		return
	}
	payload := []byte(req.Payload)
	if len(payload) == 0 {
		payload = []byte("{}")
	}
	job, err := s.store.Enqueue(r.Context(), store.EnqueueRequest{
		QueueName:   req.QueueName,
		DedupeKey:   req.DedupeKey,
		MutexKeys:   req.MutexKeys,
		Priority:    req.Priority,
		Payload:     payload,
		MaxAttempts: req.MaxAttempts,
	})
	if err != nil {
		writeErr(w, err)
		return
	}
	writeJSON(w, http.StatusCreated, jobViewOf(job))
}

func (s *Server) handleClaim(w http.ResponseWriter, r *http.Request) {
	job, err := s.store.Claim(r.Context(), r.PathValue("name"))
	if err != nil {
		writeErr(w, err)
		return
	}
	if job == nil {
		// 没有可领任务不是错误：队列为空、暂停、槽位/互斥/退避都会走到这里。
		w.WriteHeader(http.StatusNoContent)
		return
	}
	writeJSON(w, http.StatusOK, jobViewOf(job))
}

type leaseActionReq struct {
	LeaseToken  string `json:"lease_token"`
	BackoffMS   int64  `json:"backoff_ms"`
	DelayMS     int64  `json:"delay_ms"`
	Error       string `json:"error"`
	Reason      string `json:"reason"`
	TargetQueue string `json:"target_queue"`
}

func (s *Server) handleHeartbeat(w http.ResponseWriter, r *http.Request) {
	id, req, ok := parseJobAction(w, r)
	if !ok {
		return
	}
	if err := s.store.Heartbeat(r.Context(), id, req.LeaseToken); err != nil {
		writeErr(w, err)
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"ok": true})
}

func (s *Server) handleComplete(w http.ResponseWriter, r *http.Request) {
	id, req, ok := parseJobAction(w, r)
	if !ok {
		return
	}
	if err := s.store.Complete(r.Context(), id, req.LeaseToken); err != nil {
		writeErr(w, err)
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"ok": true})
}

func (s *Server) handleFail(w http.ResponseWriter, r *http.Request) {
	id, req, ok := parseJobAction(w, r)
	if !ok {
		return
	}
	backoff := time.Duration(req.BackoffMS) * time.Millisecond
	if backoff <= 0 {
		backoff = 8 * time.Second
	}
	if err := s.store.Fail(r.Context(), id, req.LeaseToken, backoff, req.Error); err != nil {
		writeErr(w, err)
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"ok": true})
}

func (s *Server) handleDefer(w http.ResponseWriter, r *http.Request) {
	id, req, ok := parseJobAction(w, r)
	if !ok {
		return
	}
	if err := s.store.Defer(r.Context(), id, req.LeaseToken, time.Duration(req.DelayMS)*time.Millisecond, req.Reason); err != nil {
		writeErr(w, err)
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"ok": true})
}

func (s *Server) handleTransfer(w http.ResponseWriter, r *http.Request) {
	id, req, ok := parseJobAction(w, r)
	if !ok {
		return
	}
	if err := s.store.Transfer(r.Context(), id, req.LeaseToken, req.TargetQueue); err != nil {
		writeErr(w, err)
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"ok": true})
}

// handleRetry 把死信任务重新入队，不需要租约令牌。
func (s *Server) handleRetry(w http.ResponseWriter, r *http.Request) {
	id, err := strconv.ParseInt(r.PathValue("id"), 10, 64)
	if err != nil {
		writeAPIError(w, http.StatusBadRequest, "invalid_request", "job id must be an integer")
		return
	}
	if err := s.store.Retry(r.Context(), id); err != nil {
		writeErr(w, err)
		return
	}
	s.logger.Warn("死信被重放", "job_id", id)
	writeJSON(w, http.StatusOK, map[string]any{"ok": true})
}

func parseJobAction(w http.ResponseWriter, r *http.Request) (int64, leaseActionReq, bool) {
	id, err := strconv.ParseInt(r.PathValue("id"), 10, 64)
	if err != nil {
		writeAPIError(w, http.StatusBadRequest, "invalid_request", "job id must be an integer")
		return 0, leaseActionReq{}, false
	}
	var req leaseActionReq
	if !readJSON(w, r, &req) {
		return 0, leaseActionReq{}, false
	}
	return id, req, true
}

// ==================== 编解码辅助 ====================

// readJSON 解析请求体：空 body 合法（走默认值），超限返回 413，语法错误返回 400。
func readJSON(w http.ResponseWriter, r *http.Request, dst any) bool {
	r.Body = http.MaxBytesReader(w, r.Body, maxBodyBytes)
	err := json.NewDecoder(r.Body).Decode(dst)
	if err == nil || errors.Is(err, io.EOF) {
		return true
	}
	var tooLarge *http.MaxBytesError
	if errors.As(err, &tooLarge) {
		writeAPIError(w, http.StatusRequestEntityTooLarge, "payload_too_large", "request body exceeds 2MiB")
		return false
	}
	writeAPIError(w, http.StatusBadRequest, "invalid_json", err.Error())
	return false
}

func intParam(q url.Values, key string) (int, error) {
	raw := q.Get(key)
	if raw == "" {
		return 0, nil
	}
	n, err := strconv.Atoi(raw)
	if err != nil {
		return 0, fmt.Errorf("%s must be an integer", key)
	}
	return n, nil
}

func writeJSON(w http.ResponseWriter, code int, data any) {
	w.Header().Set("Content-Type", "application/json; charset=utf-8")
	w.WriteHeader(code)
	_ = json.NewEncoder(w).Encode(data)
}

// writeAPIError 统一错误体：code 供程序判断，error 供人阅读。
func writeAPIError(w http.ResponseWriter, code int, slug, msg string) {
	writeJSON(w, code, map[string]any{"code": slug, "error": msg})
}

func writeErr(w http.ResponseWriter, err error) {
	switch {
	case errors.Is(err, store.ErrQueueNotFound), errors.Is(err, store.ErrJobNotFound):
		writeAPIError(w, http.StatusNotFound, "not_found", err.Error())
	case errors.Is(err, store.ErrQueueFull):
		writeAPIError(w, http.StatusConflict, "queue_full", err.Error())
	case errors.Is(err, store.ErrQueueBusy):
		writeAPIError(w, http.StatusConflict, "queue_busy", err.Error())
	case errors.Is(err, store.ErrLeaseInvalid):
		writeAPIError(w, http.StatusConflict, "lease_invalid", err.Error())
	case errors.Is(err, store.ErrDedupeConflict):
		writeAPIError(w, http.StatusConflict, "dedupe_conflict", err.Error())
	case errors.Is(err, store.ErrInvalidConfig), errors.Is(err, store.ErrInvalidRequest):
		writeAPIError(w, http.StatusBadRequest, "invalid_request", err.Error())
	default:
		writeAPIError(w, http.StatusInternalServerError, "internal_error", err.Error())
	}
}

// pq 是一个最直白的生产者-消费者压测器：
//
//	P 个生产者并发投递 N 条任务 -> LeaseQ 多队列 -> C 个消费者并发领取并交账
//
// 它只通过 HTTP 协议驱动 leaseqd，不 import 队列内部代码，因此量到的是真实服务能力。
// 跑完会核对：不丢、不重、attempts 符合预期、队列排空、运行期互斥键无并发。
//
// 用法：
//
//	go run ./pq -base http://127.0.0.1:18500 -jobs 50000 -consumers 64
//	go run ./pq -jobs 200000 -queues 32 -consumers 128 -payload 1024
package main

import (
	"bytes"
	"encoding/json"
	"flag"
	"fmt"
	"io"
	"math"
	"net/http"
	"os"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"time"
)

type client struct {
	base string
	http *http.Client
}

type jobResp struct {
	ID         int64           `json:"id"`
	Attempts   int             `json:"attempts"`
	LeaseToken string          `json:"lease_token"`
	MutexKeys  []string        `json:"mutex_keys"`
	QueueName  string          `json:"queue_name"`
	Payload    json.RawMessage `json:"payload"`
}

type queueCfg struct {
	Name       string `json:"name"`
	MaxRunning int    `json:"max_running"`
	Capacity   int    `json:"capacity"`
	LeaseMS    int    `json:"lease_ms"`
}

func newClient(base string) *client {
	return &client{
		base: strings.TrimRight(base, "/"),
		http: &http.Client{
			Timeout: 30 * time.Second,
			Transport: &http.Transport{
				MaxIdleConns:        1024,
				MaxIdleConnsPerHost: 256,
				IdleConnTimeout:     90 * time.Second,
			},
		},
	}
}

func (c *client) do(method, path string, body any, out any) (int, error) {
	var reader io.Reader
	if body != nil {
		raw, err := json.Marshal(body)
		if err != nil {
			return 0, err
		}
		reader = bytes.NewReader(raw)
	}
	req, err := http.NewRequest(method, c.base+path, reader)
	if err != nil {
		return 0, err
	}
	if body != nil {
		req.Header.Set("Content-Type", "application/json")
	}
	resp, err := c.http.Do(req)
	if err != nil {
		return 0, err
	}
	defer resp.Body.Close()
	data, err := io.ReadAll(resp.Body)
	if err != nil {
		return resp.StatusCode, err
	}
	if out != nil && len(data) > 0 {
		if err := json.Unmarshal(data, out); err != nil {
			return resp.StatusCode, err
		}
	}
	return resp.StatusCode, nil
}

func (c *client) claim(queue string) (*jobResp, error) {
	var job jobResp
	code, err := c.do(http.MethodPost, "/api/v1/queues/"+queue+"/claim", nil, &job)
	if err != nil {
		return nil, err
	}
	if code == http.StatusNoContent {
		return nil, nil
	}
	if code != http.StatusOK {
		return nil, fmt.Errorf("claim %s: HTTP %d", queue, code)
	}
	return &job, nil
}

func (c *client) complete(job *jobResp) error {
	code, err := c.do(http.MethodPost, fmt.Sprintf("/api/v1/jobs/%d/complete", job.ID),
		map[string]any{"lease_token": job.LeaseToken}, nil)
	if err != nil {
		return err
	}
	if code != http.StatusOK {
		return fmt.Errorf("complete #%d: HTTP %d", job.ID, code)
	}
	return nil
}

func (c *client) fail(job *jobResp, reason string) error {
	code, err := c.do(http.MethodPost, fmt.Sprintf("/api/v1/jobs/%d/fail", job.ID),
		map[string]any{"lease_token": job.LeaseToken, "backoff_ms": 0, "error": reason}, nil)
	if err != nil {
		return err
	}
	if code != http.StatusOK {
		return fmt.Errorf("fail #%d: HTTP %d", job.ID, code)
	}
	return nil
}

func (c *client) queueStats() (map[string]map[string]int, error) {
	var out struct {
		Queues []struct {
			Config    queueCfg `json:"config"`
			Queued    int      `json:"queued"`
			Running   int      `json:"running"`
			Retry     int      `json:"retry_wait"`
			Waiting   int      `json:"waiting_transfer"`
			Dead      int      `json:"dead"`
			Succeeded int      `json:"succeeded"`
		} `json:"queues"`
	}
	code, err := c.do(http.MethodGet, "/api/v1/queues", nil, &out)
	if err != nil {
		return nil, err
	}
	if code != http.StatusOK {
		return nil, fmt.Errorf("list queues: HTTP %d", code)
	}
	res := make(map[string]map[string]int, len(out.Queues))
	for _, q := range out.Queues {
		res[q.Config.Name] = map[string]int{
			"queued": q.Queued, "running": q.Running, "retry": q.Retry,
			"waiting": q.Waiting, "dead": q.Dead, "succeeded": q.Succeeded,
		}
	}
	return res, nil
}

// ---------- 统计 ----------

type consumerStat struct {
	ids       []int64
	latencies []time.Duration
	attempts  map[int]int
	errors    []string
}

type counters struct {
	completed atomic.Int64
	enqueued  atomic.Int64
	claims    atomic.Int64
	failures  atomic.Int64
}

// ---------- 互斥快照 ----------

type mutexWatch struct {
	mu         sync.Mutex
	violations []string
}

func (w *mutexWatch) check(c *client) {
	var page struct {
		Jobs []jobResp `json:"jobs"`
	}
	code, err := c.do(http.MethodGet, "/api/v1/jobs?status=running&limit=1000", nil, &page)
	if err != nil || code != http.StatusOK {
		return
	}
	holders := make(map[string]int64, len(page.Jobs))
	for _, job := range page.Jobs {
		for _, key := range job.MutexKeys {
			w.mu.Lock()
			if prev, ok := holders[key]; ok {
				w.violations = append(w.violations, fmt.Sprintf("%s: #%d 与 #%d", key, prev, job.ID))
			}
			holders[key] = job.ID
			w.mu.Unlock()
		}
	}
}

func main() {
	base := flag.String("base", "http://127.0.0.1:18500", "leaseqd 地址")
	jobs := flag.Int("jobs", 20000, "任务总数")
	queueCount := flag.Int("queues", 16, "队列数")
	producers := flag.Int("producers", 8, "生产者并发数")
	consumers := flag.Int("consumers", 64, "消费者并发数")
	payloadBytes := flag.Int("payload", 256, "单条 payload 约多少字节")
	retryPct := flag.Int("retry-pct", 0, "失败一次后重试的任务占比（0 表示不注入）")
	mutexGroups := flag.Int("mutex-groups", 1024, "互斥键分组数")
	timeout := flag.Duration("timeout", 10*time.Minute, "整体超时")
	keep := flag.Bool("keep-data", false, "结束后保留数据")
	flag.Parse()

	if *jobs <= 0 || *queueCount <= 0 || *consumers <= 0 {
		fmt.Fprintln(os.Stderr, "jobs/queues/consumers 必须大于 0")
		os.Exit(2)
	}

	c := newClient(*base)
	if _, err := c.queueStats(); err != nil {
		fmt.Fprintf(os.Stderr, "无法连接 %s: %v\n", *base, err)
		fmt.Fprintln(os.Stderr, "请先启动 leaseqd，或用 run_tests.sh 自动拉起临时实例。")
		os.Exit(2)
	}

	queues := make([]string, *queueCount)
	for i := range queues {
		queues[i] = fmt.Sprintf("pq.q%02d", i)
	}
	perQueue := *jobs / *queueCount
	if perQueue < 1 {
		perQueue = 1
	}
	maxRunning := *consumers / *queueCount
	if maxRunning < 8 {
		maxRunning = 8
	}
	for _, name := range queues {
		c.do(http.MethodDelete, "/api/v1/queues/"+name+"?force=true", nil, nil)
		code, err := c.do(http.MethodPut, "/api/v1/queues/"+name, queueCfg{
			Name: name, MaxRunning: maxRunning, Capacity: perQueue + 1000, LeaseMS: 60000,
		}, nil)
		if err != nil || code != http.StatusOK {
			fmt.Fprintf(os.Stderr, "创建队列 %s 失败: %d %v\n", name, code, err)
			os.Exit(1)
		}
	}

	var stats counters
	var watch mutexWatch
	stop := make(chan struct{})
	var wg sync.WaitGroup
	results := make([]consumerStat, *consumers)

	// 消费者
	for i := 0; i < *consumers; i++ {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			res := &results[id]
			res.attempts = map[int]int{}
			// 空轮询退避：几十个消费者同时扫所有队列会形成惊群，
			// 把服务端 CPU 全花在 204 上，反而拖慢生产端。
			idleWait := time.Duration(300+id%7*100) * time.Microsecond
			for {
				select {
				case <-stop:
					return
				default:
				}
				got := false
				for offset := 0; offset < len(queues); offset++ {
					queue := queues[(id+offset)%len(queues)]
					job, err := c.claim(queue)
					if err != nil {
						res.errors = append(res.errors, err.Error())
						continue
					}
					if job == nil {
						continue
					}
					got = true
					stats.claims.Add(1)
					if *retryPct > 0 && job.Attempts == 1 && int(job.ID%100) < *retryPct {
						if err := c.fail(job, "injected transient failure"); err != nil {
							res.errors = append(res.errors, err.Error())
						} else {
							stats.failures.Add(1)
						}
						continue
					}
					started := time.Now()
					if err := c.complete(job); err != nil {
						res.errors = append(res.errors, err.Error())
						continue
					}
					res.ids = append(res.ids, job.ID)
					res.latencies = append(res.latencies, time.Since(started))
					res.attempts[job.Attempts]++
					stats.completed.Add(1)
				}
				if got {
					idleWait = time.Duration(300+id%7*100) * time.Microsecond
				} else {
					time.Sleep(idleWait)
					if idleWait < 5*time.Millisecond {
						idleWait *= 2
					}
				}
			}
		}(i)
	}

	// 互斥快照：每秒看一次服务端状态
	watchDone := make(chan struct{})
	go func() {
		ticker := time.NewTicker(time.Second)
		defer ticker.Stop()
		for {
			select {
			case <-watchDone:
				return
			case <-ticker.C:
				watch.check(c)
			}
		}
	}()

	// 生产者
	start := time.Now()
	var producerWG sync.WaitGroup
	var enqueueErrors []string
	var errMu sync.Mutex
	perProducer := *jobs / *producers
	for p := 0; p < *producers; p++ {
		producerWG.Add(1)
		go func(id int) {
			defer producerWG.Done()
			from := id * perProducer
			to := from + perProducer
			if id == *producers-1 {
				to = *jobs
			}
			for i := from; i < to; i++ {
				queue := queues[i%len(queues)]
				payload := map[string]any{
					"task_id": i,
					"type":    "page",
					"target":  fmt.Sprintf("https://data.example.com/item/%08d", i),
					"params":  map[string]any{"depth": i % 4, "shard": i % 32},
				}
				if pad := *payloadBytes - 160; pad > 0 {
					payload["trace"] = strings.Repeat("x", pad)
				}
				code, err := c.do(http.MethodPost, "/api/v1/jobs", map[string]any{
					"queue_name":   queue,
					"dedupe_key":   fmt.Sprintf("pq:%08d", i),
					"mutex_keys":   []string{fmt.Sprintf("lock:%d", i%*mutexGroups)},
					"max_attempts": 3,
					"payload":      payload,
				}, nil)
				if err != nil || code != http.StatusCreated {
					errMu.Lock()
					enqueueErrors = append(enqueueErrors, fmt.Sprintf("#%d: %d %v", i, code, err))
					errMu.Unlock()
					continue
				}
				stats.enqueued.Add(1)
			}
		}(p)
	}
	producerWG.Wait()
	enqueueElapsed := time.Since(start)

	// 等消费完成
	deadline := time.Now().Add(*timeout)
	for stats.completed.Load() < int64(*jobs) {
		if time.Now().After(deadline) {
			break
		}
		time.Sleep(5 * time.Millisecond)
	}
	elapsed := time.Since(start)
	close(stop)
	wg.Wait()
	close(watchDone)

	// ---------- 对账 ----------
	fail := false
	report := func(name string, ok bool, detail string) {
		if ok {
			fmt.Printf("  PASS %s  %s\n", name, detail)
			return
		}
		fail = true
		fmt.Printf("  FAIL %s  %s\n", name, detail)
	}

	var allIDs []int64
	var allLatencies []time.Duration
	attemptMix := map[int]int{}
	var errors []string
	for i := range results {
		allIDs = append(allIDs, results[i].ids...)
		allLatencies = append(allLatencies, results[i].latencies...)
		for attempt, count := range results[i].attempts {
			attemptMix[attempt] += count
		}
		errors = append(errors, results[i].errors...)
	}
	seen := make(map[int64]struct{}, len(allIDs))
	duplicates := 0
	for _, id := range allIDs {
		if _, ok := seen[id]; ok {
			duplicates++
		}
		seen[id] = struct{}{}
	}

	statsMap, err := c.queueStats()
	if err != nil {
		fmt.Fprintf(os.Stderr, "读取队列状态失败: %v\n", err)
		os.Exit(1)
	}
	succeeded, dead, residual := 0, 0, 0
	for _, name := range queues {
		q := statsMap[name]
		succeeded += q["succeeded"]
		dead += q["dead"]
		residual += q["queued"] + q["running"] + q["retry"] + q["waiting"]
	}
	sort.Slice(allLatencies, func(i, j int) bool { return allLatencies[i] < allLatencies[j] })
	pct := func(p float64) time.Duration {
		if len(allLatencies) == 0 {
			return 0
		}
		idx := int(math.Ceil(p/100*float64(len(allLatencies)))) - 1
		if idx < 0 {
			idx = 0
		}
		return allLatencies[idx]
	}

	fmt.Printf("生产者-消费者压测: %d 任务 / %d 队列 / %d 生产者 / %d 消费者 / payload≈%dB\n",
		*jobs, *queueCount, *producers, *consumers, *payloadBytes)
	fmt.Printf("  入队 %.0f 条/秒（%s），消费 %.0f 条/秒（%s）\n",
		float64(*jobs)/enqueueElapsed.Seconds(), enqueueElapsed.Round(time.Millisecond),
		float64(stats.completed.Load())/elapsed.Seconds(), elapsed.Round(time.Millisecond))
	fmt.Printf("  延迟 p50=%s p95=%s p99=%s，队列请求 %d 次，注入失败 %d 次\n",
		pct(50).Round(time.Millisecond), pct(95).Round(time.Millisecond),
		pct(99).Round(time.Millisecond), stats.claims.Load(), stats.failures.Load())

	report("入队无错误", len(enqueueErrors) == 0, firstOr(enqueueErrors, fmt.Sprintf("enqueued=%d", stats.enqueued.Load())))
	report("消费无错误", len(errors) == 0, firstOr(errors, fmt.Sprintf("completed=%d", stats.completed.Load())))
	report("任务全部完成", int(stats.completed.Load()) == *jobs,
		fmt.Sprintf("completed=%d want=%d", stats.completed.Load(), *jobs))
	report("没有任务被重复领取", duplicates == 0, fmt.Sprintf("duplicates=%d distinct=%d", duplicates, len(seen)))
	report("服务端成功数一致", succeeded == *jobs, fmt.Sprintf("succeeded=%d want=%d", succeeded, *jobs))
	report("没有意外死信", dead == 0, fmt.Sprintf("dead=%d", dead))
	report("队列已排空", residual == 0, fmt.Sprintf("queued+running+retry=%d", residual))
	report("互斥键无并发", len(watch.violations) == 0, firstOr(watch.violations, "0 violations"))
	report("attempts 符合预期", func() bool {
		if *retryPct == 0 {
			return len(attemptMix) == 1 && attemptMix[1] == *jobs
		}
		return attemptMix[1] > 0 && attemptMix[2] > 0 && attemptMix[1]+attemptMix[2] == *jobs
	}(), fmt.Sprintf("attempts 分布=%v", attemptMix))

	if !*keep {
		for _, name := range queues {
			c.do(http.MethodDelete, "/api/v1/queues/"+name+"?force=true", nil, nil)
		}
	} else {
		fmt.Printf("  数据已保留：%s/\n", *base)
	}
	if fail {
		os.Exit(1)
	}
	fmt.Println("  PASS 全部对账通过")
}

func firstOr(items []string, fallback string) string {
	if len(items) > 0 {
		return items[0]
	}
	return fallback
}

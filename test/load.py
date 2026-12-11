#!/usr/bin/env python3
"""LeaseQ 负载对账：按可配置的任务量、并发和故障注入跑一轮真实业务负载，最后对账。

测的仍然是队列业务，不是某个行业脚本：

  * 多队列、多 worker、混合优先级，payload 是普通业务 JSON（可配置大小）
  * 故障注入是"业务语义"级别的：
        重试   —— 任务失败 N 次后成功（验证退避与 attempts）
        延期   —— 下游限流，Defer 后重排（验证不消耗尝试次数）
        崩溃   —— worker 领到任务后失联（验证租约过期回收与 fencing）
        毒丸   —— 永远失败的任务（验证死信与 attempts 上限）
  * 中途还会暂停一条队列，验证"暂停只停派单、恢复后继续消费"

最后逐条对账：
  1. 计划的任务要么成功要么死信，不能丢、不能多
  2. 每条任务只成功一次
  3. 成功任务的 attempts 与故障剧本完全一致
  4. 毒丸任务 attempts == max_attempts，且只出现在死信里
  5. 延期没有消耗尝试次数、崩溃任务被恢复且 attempts +1
  6. 同一互斥键从未被两个 worker 同时处理
  7. 队列统计与任务状态一致，跑完没有残留
  8. 吞吐与延迟报表

用法：
    python3 load.py --base-url http://127.0.0.1:18500
    python3 load.py --jobs 20000 --workers 64 --queues 8 --payload-bytes 2000
    python3 load.py --retry-pct 0 --defer-count 0 --crash-count 0   # 只测纯吞吐
"""

from __future__ import annotations

import argparse
import json
import random
import statistics
import sys
import threading
import time
import urllib.parse
from collections import Counter, defaultdict
from dataclasses import dataclass, field

from common import Client, Report, dim, green, red  # noqa: E402


# ---------------------------------------------------------------------------
# 故障剧本：由 task_id 决定，所有 worker 必须得到同一结论
# ---------------------------------------------------------------------------


@dataclass(frozen=True)
class Plan:
    dead: bool
    retries: int
    defer: bool
    crash: bool

    def expected_attempts(self, max_attempts: int) -> int:
        if self.dead:
            return max_attempts
        return 1 + self.retries + (1 if self.crash else 0)


@dataclass(frozen=True)
class Workload:
    jobs: int
    retry_pct: int
    dead_count: int
    defer_count: int
    crash_count: int

    def plan(self, task_id: int) -> Plan:
        # 前若干条留给毒丸/延期/崩溃，互不重叠，便于精确对账
        dead = task_id < self.dead_count
        defer = self.dead_count <= task_id < self.dead_count + self.defer_count
        crash = (self.dead_count + self.defer_count
                 <= task_id < self.dead_count + self.defer_count + self.crash_count)
        special = dead or defer or crash
        retries = 0 if special else (2 if task_id % 100 < self.retry_pct else 0)
        return Plan(dead=dead, retries=retries, defer=defer, crash=crash)


# ---------------------------------------------------------------------------
# 负载执行
# ---------------------------------------------------------------------------


class LoadRun:
    def __init__(self, client: Client, args) -> None:
        self.client = client
        self.args = args
        self.workload = Workload(args.jobs, args.retry_pct, args.dead_count,
                                 args.defer_count, args.crash_count)
        self.queues = [f"load.q{i}" for i in range(args.queues)]
        self.report = Report()
        self.lock = threading.Lock()
        self.stop = threading.Event()
        self.success: dict[int, int] = {}          # task_id -> attempts（成功时）
        self.failures: Counter = Counter()         # task_id -> 失败次数（含毒丸）
        self.deferred: set[int] = set()
        self.crashed: set[int] = set()
        self.recovered: set[int] = set()
        self.claims: Counter = Counter()           # queue -> 领取次数
        self.dead_ids: set[int] = set()
        self.active_tasks: dict[str, set[int]] = defaultdict(set)
        self.mutex_violations: list[str] = []
        self.server_violations: list[str] = []
        self.errors: list[str] = []
        self.latencies: list[float] = []
        self.deferrals = 0
        self.enqueue_elapsed = 0.0
        self.run_elapsed = 0.0

    # ---- 基础设施 ----

    def api(self, method, path, body=None):
        return self.client.call(method, path, body)

    def queue_path(self, name: str, suffix: str = "") -> str:
        return f"/api/v1/queues/{urllib.parse.quote(name)}{suffix}"

    def ensure_queues(self) -> None:
        for queue in self.queues:
            self.api("DELETE", self.queue_path(queue, "?force=true"))
            status, body = self.api("PUT", self.queue_path(queue), {
                "max_running": self.args.max_running,
                "capacity": self.args.jobs // len(self.queues) + 1000,
                "lease_ms": self.args.lease_ms,
                "reserve_slots": 1 if self.args.max_running > 1 else 0,
            })
            if status != 200:
                raise RuntimeError(f"创建 {queue} 失败: {status} {body}")

    def payload(self, task_id: int) -> dict:
        base = {
            "task_id": task_id,
            "type": ["page", "api", "feed"][task_id % 3],
            "target": f"https://data.example.com/item/{task_id:08d}",
            "params": {"depth": task_id % 4, "lang": "zh", "shard": task_id % 16},
            "enqueued_at": time.strftime("%Y-%m-%dT%H:%M:%S%z"),
        }
        target_bytes = self.args.payload_bytes
        encoded = json.dumps(base, ensure_ascii=False).encode()
        pad = max(0, target_bytes - len(encoded) - 16)
        base["trace"] = "x" * pad
        return base

    # ---- 生产 ----

    def produce(self) -> None:
        started = time.time()

        def chunk(offset: int) -> None:
            for task_id in range(offset, self.args.jobs, 8):
                priority = -1 if task_id % 10 == 7 else (10 if task_id % 10 == 0 else 0)
                mutex = [f"lock:{task_id % self.args.mutex_groups}"]
                status, body = self.api("POST", "/api/v1/jobs", {
                    "queue_name": self.queues[task_id % len(self.queues)],
                    "dedupe_key": f"job:{task_id}",
                    "mutex_keys": mutex,
                    "priority": priority,
                    "max_attempts": self.args.max_attempts,
                    "payload": self.payload(task_id),
                })
                if status != 201:
                    with self.lock:
                        self.errors.append(f"入队 #{task_id}: {status} {body}")

        threads = [threading.Thread(target=chunk, args=(offset,)) for offset in range(8)]
        for thread in threads:
            thread.start()
        for thread in threads:
            thread.join()
        self.enqueue_elapsed = time.time() - started
        self.report.check("全部任务入队成功", not self.errors,
                          self.errors[0] if self.errors else
                          f"{self.args.jobs} 条 / {self.enqueue_elapsed:.2f}s")

    # ---- 优先级冒烟（在负载前，队列空闲，结论确定） ----

    def priority_smoke(self) -> None:
        queue = "load.probe"
        self.api("DELETE", self.queue_path(queue, "?force=true"))
        self.api("PUT", self.queue_path(queue), {
            "max_running": 4, "capacity": 10, "lease_ms": 30000, "reserve_slots": 1,
        })
        order = []
        for key, priority in (("p-normal-1", 0), ("p-normal-2", 0), ("p-high", 10), ("p-low", -1)):
            self.api("POST", "/api/v1/jobs", {
                "queue_name": queue,
                "dedupe_key": key,
                "priority": priority,
                "max_attempts": 1,
                "payload": {"task_id": -1},
            })
        for _ in range(4):
            status, job = self.api("POST", self.queue_path(queue, "/claim"))
            if status != 200:
                break
            order.append(job["dedupe_key"])
            self.api("POST", f"/api/v1/jobs/{job['id']}/complete",
                     {"lease_token": job["lease_token"]})
        self.report.check("优先级冒烟：高优 -> 先进先出 -> 低优",
                          order == ["p-high", "p-normal-1", "p-normal-2", "p-low"],
                          " -> ".join(order))
        self.api("DELETE", self.queue_path(queue, "?force=true"))

    # ---- 消费 ----

    def worker(self, worker_id: int) -> None:
        queues = self.queues[worker_id % len(self.queues):] + self.queues[:worker_id % len(self.queues)]
        work_sleep = self.args.work_ms / 1000.0
        while not self.stop.is_set():
            job = None
            for queue in queues:
                status, candidate = self.api("POST", self.queue_path(queue, "/claim"))
                if status == 200:
                    job = candidate
                    with self.lock:
                        self.claims[queue] += 1
                    break
                if status != 204:
                    with self.lock:
                        self.errors.append(f"claim {queue}: {status}")
                    time.sleep(0.01)
                    break
            if job is None:
                time.sleep(0.001)
                continue
            try:
                self.process(job)
            except Exception as exc:  # noqa: BLE001
                with self.lock:
                    self.errors.append(f"处理 #{job.get('id')} 异常: {exc}")

    def process(self, job: dict) -> None:
        payload = job["payload"]
        task_id = payload["task_id"]
        plan = self.workload.plan(task_id)
        key = f"lock:{task_id % self.args.mutex_groups}"

        with self.lock:
            self.active_tasks[key].add(task_id)
            if len(self.active_tasks[key]) > 1:
                others = sorted(self.active_tasks[key] - {task_id})
                self.mutex_violations.append(f"{key} 并发：task {task_id} 与 {others}")
        released = False

        def release_window() -> None:
            nonlocal released
            if released:
                return
            released = True
            with self.lock:
                self.active_tasks[key].discard(task_id)
                if not self.active_tasks[key]:
                    self.active_tasks.pop(key, None)

        started = time.time()
        try:
            if plan.crash and job["attempts"] == 1:
                with self.lock:
                    self.crashed.add(task_id)
                return  # 不续租、不交账，等租约过期
            if plan.crash and task_id not in self.recovered:
                with self.lock:
                    self.recovered.add(task_id)

            if self.args.work_ms:
                time.sleep(self.args.work_ms / 1000.0)

            # 本地互斥窗口只覆盖"处理"本身。终态请求一旦发出，服务端就已经释放互斥键，
            # 另一个任务此时开始是合法行为，不能算并发违规。
            release_window()

            if plan.defer and task_id not in self.deferred and job["attempts"] == 1:
                status, body = self.api("POST", f"/api/v1/jobs/{job['id']}/defer",
                                        {"lease_token": job["lease_token"],
                                         "delay_ms": self.args.defer_ms,
                                         "reason": "downstream rate limited"})
                if status != 200:
                    with self.lock:
                        self.errors.append(f"defer #{task_id}: {status} {body}")
                    return
                with self.lock:
                    self.deferred.add(task_id)
                    self.deferrals += 1
                return

            if plan.dead or job["attempts"] <= plan.retries:
                status, body = self.api("POST", f"/api/v1/jobs/{job['id']}/fail",
                                        {"lease_token": job["lease_token"],
                                         "backoff_ms": self.args.backoff_ms,
                                         "error": "injected failure" if plan.dead else "transient failure"})
                if status != 200:
                    with self.lock:
                        self.errors.append(f"fail #{task_id}: {status} {body}")
                    return
                with self.lock:
                    self.failures[task_id] += 1
                    if plan.dead and self.failures[task_id] >= self.args.max_attempts:
                        self.dead_ids.add(task_id)
                return

            status, body = self.api("POST", f"/api/v1/jobs/{job['id']}/complete",
                                    {"lease_token": job["lease_token"]})
            if status != 200:
                with self.lock:
                    self.errors.append(f"complete #{task_id}: {status} {body}")
                return
            with self.lock:
                self.success[task_id] = job["attempts"]
                self.latencies.append((time.time() - started) * 1000)
        finally:
            release_window()

    def sample_server_mutex(self) -> None:
        """独立于 worker 的第二重校验：服务端快照里同一互斥键不能有两个持有者。

        只查 running / waiting_transfer 两种状态：它们最多几十条，不会像全量列表那样
        持锁扫描+复制上千条 payload，避免测试工具本身拖慢被测队列。
        """
        holders: dict[str, int] = {}
        for status_name in ("running", "waiting_transfer"):
            code, page = self.api("GET", f"/api/v1/jobs?status={status_name}&limit=1000")
            if code != 200:
                return
            for job in page["jobs"]:
                for key in job.get("mutex_keys") or []:
                    if key in holders:
                        with self.lock:
                            self.server_violations.append(f"{key}: #{holders[key]} 与 #{job['id']}")
                    holders[key] = job["id"]

    # ---- 暂停/恢复 ----

    def pause_probe(self) -> None:
        queue = self.queues[1 % len(self.queues)]
        status, _ = self.api("POST", self.queue_path(queue, "/pause"))
        self.report.check("负载中途暂停队列", status == 200, f"queue={queue}")
        results = [self.api("POST", self.queue_path(queue, "/claim"))[0] for _ in range(3)]
        self.report.check("暂停期间直接领取返回 204", all(code == 204 for code in results),
                          f"codes={results}")
        time.sleep(self.args.pause_seconds)
        status, _ = self.api("POST", self.queue_path(queue, "/resume"))
        self.report.check("恢复队列", status == 200, f"queue={queue}")

    # ---- 对账 ----

    def queue_totals(self) -> int:
        status, data = self.api("GET", "/api/v1/queues")
        if status != 200:
            return 1
        total = 0
        for queue in data.get("queues", []):
            if queue["config"]["name"] in self.queues:
                total += (queue["queued"] + queue["running"] + queue["retry_wait"] +
                          queue["waiting_transfer"])
        return total

    def status_totals(self) -> dict[str, int]:
        totals = Counter()
        for queue in self.queues:
            for status in ("succeeded", "dead", "queued", "running", "retry_wait"):
                code, page = self.api("GET", f"/api/v1/jobs?queue={urllib.parse.quote(queue)}"
                                             f"&status={status}&limit=1")
                if code != 200:
                    raise RuntimeError(f"查询 {queue}/{status} 失败: {code}")
                totals[status] += page["total"]
        return totals

    def verify(self) -> None:
        print(f"\n{dim('==')} 对账")
        workload = self.workload
        expected_success = self.args.jobs - self.args.dead_count
        expected_dead = self.args.dead_count

        self.report.check("没有协议/处理错误", not self.errors,
                          self.errors[0] if self.errors else "")
        self.report.check("互斥键从未被两个 worker 同时处理",
                          not self.mutex_violations and not self.server_violations,
                          (self.mutex_violations + self.server_violations)[0]
                          if (self.mutex_violations or self.server_violations) else "")

        totals = self.status_totals()
        self.report.check("成功数与剧本一致", totals["succeeded"] == expected_success,
                          f"succeeded={totals['succeeded']} expect={expected_success}")
        self.report.check("死信数与剧本一致", totals["dead"] == expected_dead,
                          f"dead={totals['dead']} expect={expected_dead}")
        self.report.check("队列无残留", self.queue_totals() == 0,
                          f"waiting={self.queue_totals()}")
        self.report.check("成功集合无重复", len(self.success) == expected_success,
                          f"distinct={len(self.success)}")

        # 逐条校验 attempts 剧本
        bad_attempts = []
        for task_id, attempts in self.success.items():
            want = workload.plan(task_id).expected_attempts(self.args.max_attempts)
            if attempts != want:
                bad_attempts.append(f"#{task_id}: got {attempts} want {want}")
        self.report.check("成功任务的 attempts 与剧本一致", not bad_attempts,
                          bad_attempts[0] if bad_attempts else f"checked={len(self.success)}")

        bad_dead = [task_id for task_id in self.dead_ids
                    if self.failures[task_id] != self.args.max_attempts]
        self.report.check("毒丸任务 attempts == max_attempts", not bad_dead,
                          f"bad={len(bad_dead)}")
        self.report.check("毒丸全部进入死信",
                          self.dead_ids == set(range(self.args.dead_count)),
                          f"dead_ids={len(self.dead_ids)}")

        self.report.check("延期次数与剧本一致（且未消耗 attempts）",
                          self.deferrals == self.args.defer_count,
                          f"deferrals={self.deferrals} expect={self.args.defer_count}")
        self.report.check("崩溃任务全部被租约回收并恢复",
                          self.recovered == self.crashed and
                          len(self.crashed) == self.args.crash_count,
                          f"crashed={len(self.crashed)} recovered={len(self.recovered)}")

        # 统计口径：每个队列 stats 与状态列表一致
        status, data = self.api("GET", "/api/v1/queues")
        mismatch = []
        for queue in data.get("queues", []):
            name = queue["config"]["name"]
            if name not in self.queues:
                continue
            for field_name, status_name in (("succeeded", "succeeded"), ("dead", "dead"),
                                            ("queued", "queued"), ("running", "running"),
                                            ("retry_wait", "retry_wait")):
                code, page = self.api("GET", f"/api/v1/jobs?queue={urllib.parse.quote(name)}"
                                             f"&status={status_name}&limit=1")
                if page["total"] != queue[field_name]:
                    mismatch.append(f"{name}.{field_name} {queue[field_name]}!={page['total']}")
        self.report.check("队列统计与任务状态列表一致", not mismatch,
                          mismatch[0] if mismatch else f"{len(self.queues)} 条队列")

    # ---- 执行 ----

    def run(self) -> int:
        started = time.time()
        print(f"LeaseQ 负载对账：{len(self.queues)} 队列 / {self.args.jobs} 任务 / "
              f"{self.args.workers} worker / payload≈{self.args.payload_bytes}B")
        print(dim(f"  故障剧本：重试 {self.args.retry_pct}% / 死信 {self.args.dead_count} / "
                  f"延期 {self.args.defer_count} / 崩溃 {self.args.crash_count}"))

        self.ensure_queues()
        self.priority_smoke()
        self.produce()

        threads = [threading.Thread(target=self.worker, args=(index,), daemon=True)
                   for index in range(self.args.workers)]
        run_started = time.time()
        for thread in threads:
            thread.start()

        # 等到大约三分之一完成时做一次暂停/恢复
        paused = False
        deadline = run_started + self.args.timeout
        idle_since = None
        last_sample = 0.0
        while time.time() < deadline:
            with self.lock:
                done = len(self.success) + len(self.dead_ids)
            if not paused and done >= max(1, self.args.jobs // 3):
                self.pause_probe()
                paused = True
                continue
            if self.queue_totals() == 0:
                if idle_since is None:
                    idle_since = time.time()
                elif time.time() - idle_since > 0.8:
                    break
            else:
                idle_since = None
            if time.time() - last_sample >= 1.0:
                last_sample = time.time()
                self.sample_server_mutex()
            time.sleep(0.05)

        self.run_elapsed = time.time() - run_started
        self.stop.set()
        for thread in threads:
            thread.join(timeout=15)

        self.report.check("负载在超时前跑完", self.run_elapsed < self.args.timeout,
                          f"{self.run_elapsed:.1f}s")
        self.verify()
        self.print_report()

        print("\n" + "=" * 72)
        if self.report.failed:
            print(red(f"失败 {len(self.report.failed)} 项 / 通过 {self.report.passed} 项，"
                      f"总耗时 {time.time() - started:.1f}s"))
            for name in self.report.failed:
                print(f"  - {name}")
            return 1
        print(green(f"对账通过：{self.report.passed} 项断言，"
                    f"总耗时 {time.time() - started:.1f}s"))
        return 0

    def print_report(self) -> None:
        with self.lock:
            success = len(self.success)
            dead = len(self.dead_ids)
            latencies = sorted(self.latencies)
        p50 = latencies[len(latencies) // 2] if latencies else 0
        p95 = latencies[int(len(latencies) * 0.95)] if latencies else 0
        print(f"\n{dim('-- 负载报告 --')}")
        print(f"  入队 {self.args.jobs} 条 / {self.enqueue_elapsed:.2f}s，"
              f"消费 {success + dead} 条 / {self.run_elapsed:.2f}s，"
              f"吞吐 {(success + dead) / self.run_elapsed:,.0f} 条/秒")
        print(f"  成功 {success}，死信 {dead}，重试 {sum(self.failures.values())} 次，"
              f"延期 {self.deferrals} 次，崩溃恢复 {len(self.recovered)} 次")
        print(f"  处理延迟 p50 {p50:.0f}ms / p95 {p95:.0f}ms")

    def cleanup(self) -> None:
        for queue in self.queues + ["load.probe"]:
            self.api("DELETE", self.queue_path(queue, "?force=true"))


def main() -> int:
    parser = argparse.ArgumentParser(description="LeaseQ 负载对账")
    parser.add_argument("--base-url", default="http://127.0.0.1:18500")
    parser.add_argument("--queues", type=int, default=4)
    parser.add_argument("--jobs", type=int, default=5000)
    parser.add_argument("--workers", type=int, default=32)
    parser.add_argument("--max-running", type=int, default=16)
    parser.add_argument("--mutex-groups", type=int, default=50)
    parser.add_argument("--payload-bytes", type=int, default=400)
    parser.add_argument("--max-attempts", type=int, default=3)
    parser.add_argument("--retry-pct", type=int, default=10, help="需要重试两次的任务占比")
    parser.add_argument("--dead-count", type=int, default=5, help="永远失败的毒丸任务数")
    parser.add_argument("--defer-count", type=int, default=10, help="被限流延期一次的任务数")
    parser.add_argument("--crash-count", type=int, default=10, help="模拟 worker 崩溃的任务数")
    parser.add_argument("--backoff-ms", type=int, default=60)
    parser.add_argument("--defer-ms", type=int, default=200)
    parser.add_argument("--work-ms", type=int, default=2, help="每条任务的模拟处理耗时")
    parser.add_argument("--lease-ms", type=int, default=1500)
    parser.add_argument("--pause-seconds", type=float, default=0.6)
    parser.add_argument("--timeout", type=float, default=300)
    parser.add_argument("--keep-data", action="store_true", help="结束后保留 load.* 队列")
    args = parser.parse_args()

    if args.jobs <= args.dead_count + args.defer_count + args.crash_count:
        raise SystemExit("任务数必须大于死信+延期+崩溃的任务数")
    if args.queues < 2:
        raise SystemExit("至少需要 2 条队列（暂停验证需要）")

    client = Client(args.base_url)
    try:
        status, _ = client.call("GET", "/api/v1/queues")
    except Exception as exc:  # noqa: BLE001
        print(red(f"无法连接 {args.base_url}: {exc}"))
        return 2
    if status != 200:
        print(red(f"{args.base_url}/api/v1/queues 返回 {status}"))
        return 2

    run = LoadRun(client, args)
    try:
        return run.run()
    finally:
        if not args.keep_data:
            run.cleanup()


if __name__ == "__main__":
    sys.exit(main())

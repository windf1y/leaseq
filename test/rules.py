#!/usr/bin/env python3
"""LeaseQ 业务规则验收：把队列当成一个对外承诺语义的组件来测。

测的是"队列答应过什么"，不是函数返回值，也不是某个具体抓取业务：

  R1  入队与幂等：同键未结束只保留一条，结束后可重新入队
  R2  容量背压：只统计等待中的任务，running 不占容量；满了返回 queue_full
  R3  领取顺序：优先级高的先领，同优先级先来先领
  R4  保底槽位：负优先级任务不能用保底槽，高优在跑时补采必须让路
  R5  互斥键：跨队列全局互斥，换道等待期间仍然占锁
  R6  租约续租：心跳能真正延长租约，过期前交账有效
  R7  租约过期：过期令牌被 fencing 拒绝，任务被回收后重新派发
  R8  失败退避：退避期内不可领取，到期重试，次数耗尽进死信
  R9  延期重排：Defer 不消耗尝试次数（否则会被误判死信）
  R10 死信重放：dead 可人工重放，重放后次数清零；非死信不能重放
  R11 换道：释放租约与槽位、重置尝试次数、保留互斥键；非法换道被拒
  R12 暂停/清空/删除：暂停只停派单不拒收；清空只清等待；有运行任务时禁止直接删除
  R13 统计口径：队列统计与任务状态列表一致，等待任务要能解释卡在哪
  R14 列表分页：limit/offset/status/queue 过滤与 total 正确
  R15 面板与协议：控制台可打开、错误体统一、非法请求被拒
  R16 并发幂等：40 个并发同键请求只落一条任务
  R17 并发恰好一次：多 worker 抢 600 条任务，不重不漏

数据只是一个普通业务负载（payload 是任意 JSON），脚本不假设任何行业。

用法：
    python3 rules.py --base-url http://127.0.0.1:18500
    python3 rules.py --only R7,R11        # 只跑指定规则
"""

from __future__ import annotations

import argparse
import threading
import urllib.parse
import sys
import time
import traceback

from common import Client, Report, dim, green, red  # noqa: E402


class BusinessRules:
    def __init__(self, client: Client) -> None:
        self.client = client
        self.report = Report()

    # ---------------- 基础设施 ----------------

    def api(self, method, path, body=None, raw_body=None):
        return self.client.call(method, path, body, raw_body)

    def queue_path(self, name: str, suffix: str = "") -> str:
        return f"/api/v1/queues/{urllib.parse.quote(name)}{suffix}"

    def ensure_queue(self, name: str, *, max_running: int = 4, capacity: int = 100,
                     lease_ms: int = 30000, reserve_slots: int = 0) -> str:
        self.api("DELETE", self.queue_path(name, "?force=true"))
        status, body = self.api("PUT", self.queue_path(name), {
            "max_running": max_running,
            "capacity": capacity,
            "lease_ms": lease_ms,
            "reserve_slots": reserve_slots,
        })
        if status != 200:
            raise RuntimeError(f"创建队列 {name} 失败: {status} {body}")
        return name

    def enqueue(self, queue: str, key: str, *, mutex=None, priority: int = 0,
                max_attempts: int = 3, payload=None):
        return self.api("POST", "/api/v1/jobs", {
            "queue_name": queue,
            "dedupe_key": key,
            "mutex_keys": mutex or [],
            "priority": priority,
            "max_attempts": max_attempts,
            "payload": payload if payload is not None else {"biz_id": key},
        })

    def claim(self, queue: str):
        return self.api("POST", self.queue_path(queue, "/claim"))

    def complete(self, job: dict):
        return self.api("POST", f"/api/v1/jobs/{job['id']}/complete",
                        {"lease_token": job["lease_token"]})

    def fail(self, job: dict, *, backoff_ms: int = 0, reason: str = "biz failure"):
        return self.api("POST", f"/api/v1/jobs/{job['id']}/fail",
                        {"lease_token": job["lease_token"], "backoff_ms": backoff_ms,
                         "error": reason})

    def defer(self, job: dict, *, delay_ms: int, reason: str = "downstream busy"):
        return self.api("POST", f"/api/v1/jobs/{job['id']}/defer",
                        {"lease_token": job["lease_token"], "delay_ms": delay_ms,
                         "reason": reason})

    def transfer(self, job: dict, target: str):
        return self.api("POST", f"/api/v1/jobs/{job['id']}/transfer",
                        {"lease_token": job["lease_token"], "target_queue": target})

    def status_total(self, queue: str, status: str) -> int:
        code, page = self.api("GET", f"/api/v1/jobs?queue={urllib.parse.quote(queue)}"
                                     f"&status={status}&limit=1")
        if code != 200:
            raise RuntimeError(f"查询 {queue}/{status} 失败: {code} {page}")
        return page["total"]

    def queue_stats(self, queue: str) -> dict:
        code, data = self.api("GET", "/api/v1/queues")
        if code != 200:
            raise RuntimeError(f"查询队列失败: {code} {data}")
        for item in data["queues"]:
            if item["config"]["name"] == queue:
                return item
        raise RuntimeError(f"队列 {queue} 不存在")

    # ---------------- R1 幂等 ----------------

    def r01_dedupe(self) -> None:
        self.report.section("R1 入队与幂等")
        queue = self.ensure_queue("rules.dedupe", max_running=2, capacity=10)

        code, first = self.enqueue(queue, "order:1001")
        self.report.check("首次入队成功", code == 201 and first["status"] == "queued")
        code, again = self.enqueue(queue, "order:1001")
        self.report.check("等待中同键合并为同一条", code == 201 and again["id"] == first["id"],
                          f"id={again['id']}")

        code, claimed = self.claim(queue)
        self.report.check("可以领取", code == 200)
        code, running_dup = self.enqueue(queue, "order:1001")
        self.report.check("运行中同键继续合并", running_dup["id"] == claimed["id"])
        self.complete(claimed)
        code, fresh = self.enqueue(queue, "order:1001")
        self.report.check("任务结束后同键可重新建单", fresh["id"] != first["id"],
                          f"old={first['id']} new={fresh['id']}")

        # 不同优先级不改变幂等语义：键相同必须合并
        self.enqueue(queue, "order:2002", priority=-1)
        code, high_dup = self.enqueue(queue, "order:2002", priority=10)
        self.report.check("同键不同优先级仍然合并", code == 201 and high_dup["priority"] == -1,
                          f"priority={high_dup['priority']}")

    # ---------------- R2 容量 ----------------

    def r02_capacity(self) -> None:
        self.report.section("R2 容量背压")
        queue = self.ensure_queue("rules.capacity", max_running=4, capacity=2)

        self.enqueue(queue, "cap-a")
        self.enqueue(queue, "cap-b")
        code, body = self.enqueue(queue, "cap-c")
        self.report.check("等待容量满时拒绝入队",
                          code == 409 and body.get("code") == "queue_full",
                          f"status={code} code={body.get('code')}")
        self.report.check("容量统计不含运行中任务",
                          self.queue_stats(queue)["queued"] == 2)

        code, claimed = self.claim(queue)
        self.report.check("领取一条", code == 200)
        code, _ = self.enqueue(queue, "cap-c")
        self.report.check("有任务运行后容量空出一格", code == 201, f"status={code}")
        code, body = self.enqueue(queue, "cap-d")
        self.report.check("再次填满后仍拒绝", code == 409 and body.get("code") == "queue_full")
        self.complete(claimed)

        # 暂停只停派单，不拒收：业务上允许先把下游任务攒着
        paused = self.ensure_queue("rules.paused", max_running=2, capacity=5)
        self.api("POST", self.queue_path(paused, "/pause"))
        code, _ = self.enqueue(paused, "pause-a")
        self.report.check("暂停期间仍可入队", code == 201, f"status={code}")
        code, _ = self.claim(paused)
        self.report.check("暂停期间不派单", code == 204, f"status={code}")
        self.report.check("暂停期间任务保留在等待队列",
                          self.queue_stats(paused)["queued"] == 1)

    # ---------------- R3 顺序 ----------------

    def r03_order(self) -> None:
        self.report.section("R3 领取顺序（优先级 + 先来先领）")
        queue = self.ensure_queue("rules.order", max_running=4, capacity=20)

        for key in ("fifo-1", "fifo-2", "fifo-3"):
            self.enqueue(queue, key)
        self.enqueue(queue, "high", priority=10)
        self.enqueue(queue, "low", priority=-1)

        order = []
        for _ in range(5):
            code, job = self.claim(queue)
            if code != 200:
                self.report.check("连续领取 5 条", False, f"status={code}")
                return
            order.append(job["dedupe_key"])
            self.complete(job)
        self.report.check("领取顺序 = 高优 -> 同优先进先出 -> 低优",
                          order == ["high", "fifo-1", "fifo-2", "fifo-3", "low"],
                          " -> ".join(order))

    # ---------------- R4 保底槽 ----------------

    def r04_reserve(self) -> None:
        self.report.section("R4 保底槽位")
        queue = self.ensure_queue("rules.reserve", max_running=2, capacity=20, reserve_slots=1)

        self.enqueue(queue, "backfill-1", priority=-1)
        self.enqueue(queue, "normal-1", priority=0)
        code, first = self.claim(queue)
        self.report.check("正常任务先于补采领取", code == 200 and first["dedupe_key"] == "normal-1",
                          f"got={first.get('dedupe_key') if first else None}")
        code, _ = self.claim(queue)
        self.report.check("仅剩保底槽时，补采必须让路", code == 204, f"status={code}")
        self.complete(first)
        code, backfill = self.claim(queue)
        self.report.check("普通槽位空出后补采才能跑",
                          code == 200 and backfill["dedupe_key"] == "backfill-1",
                          f"got={backfill.get('dedupe_key') if backfill else None}")

    # ---------------- R5 互斥键 ----------------

    def r05_mutex(self) -> None:
        self.report.section("R5 互斥键（跨队列 + 换道期占锁）")
        queue_a = self.ensure_queue("rules.mutex.a", max_running=2, capacity=10)
        queue_b = self.ensure_queue("rules.mutex.b", max_running=2, capacity=10)

        self.enqueue(queue_a, "site-a-1", mutex=["site:alpha"])
        self.enqueue(queue_b, "site-a-2", mutex=["site:alpha"])
        code, held = self.claim(queue_a)
        self.report.check("A 队列先领到并占锁", code == 200)
        code, _ = self.claim(queue_b)
        self.report.check("B 队列同键任务被全局互斥拦住", code == 204, f"status={code}")

        # 换道期间仍然占锁：把 A 的任务换到 B，再往 A 塞一条同键任务
        code, _ = self.transfer(held, queue_b)
        self.report.check("任务换道到 B", code == 200, f"status={code}")
        self.enqueue(queue_a, "site-a-3", mutex=["site:alpha"])
        code, _ = self.claim(queue_a)
        self.report.check("换道等待期间互斥键不释放", code == 204, f"status={code}")
        code, moved = self.claim(queue_b)
        self.report.check("B 队列可以领取换道过来的任务", code == 200 and moved["id"] == held["id"])
        self.complete(moved)
        code, _ = self.claim(queue_a)
        self.report.check("任务结束后互斥键释放", code == 200, f"status={code}")

    # ---------------- R6 续租 ----------------

    def r06_heartbeat(self) -> None:
        self.report.section("R6 租约续租")
        queue = self.ensure_queue("rules.heartbeat", max_running=2, capacity=10, lease_ms=1500)
        self.enqueue(queue, "long-task")
        code, job = self.claim(queue)
        if code != 200:
            self.report.check("领取长任务", False, f"status={code}")
            return

        time.sleep(1.0)
        code, _ = self.api("POST", f"/api/v1/jobs/{job['id']}/heartbeat",
                           {"lease_token": job["lease_token"]})
        self.report.check("续租成功", code == 200, f"status={code}")
        time.sleep(1.0)  # 累计 2.0s：超过原始 1.5s，但在续租后的 2.5s 内
        code, body = self.complete(job)
        self.report.check("续租后超过原始租约仍可交账", code == 200,
                          f"status={code} {body if code != 200 else ''}")

    # ---------------- R7 过期与 fencing ----------------

    def r07_lease_expiry(self) -> None:
        self.report.section("R7 租约过期与 fencing")
        queue = self.ensure_queue("rules.expiry", max_running=2, capacity=10, lease_ms=400)
        self.enqueue(queue, "slow-page", max_attempts=3)
        code, first = self.claim(queue)
        if code != 200:
            self.report.check("领取任务", False, f"status={code}")
            return
        old_token = first["lease_token"]

        time.sleep(0.7)
        code, body = self.complete(first)
        self.report.check("过期令牌交账被拒绝",
                          code == 409 and body.get("code") == "lease_invalid",
                          f"status={code} code={body.get('code')}")
        code, _ = self.api("POST", f"/api/v1/jobs/{first['id']}/heartbeat",
                           {"lease_token": old_token})
        self.report.check("过期令牌续租被拒绝", code == 409, f"status={code}")

        code, reclaimed = self.claim(queue)
        self.report.check("过期任务被回收并重新派发",
                          code == 200 and reclaimed["id"] == first["id"], f"status={code}")
        self.report.check("重新派发使用新令牌", reclaimed["lease_token"] != old_token)
        code, _ = self.complete(reclaimed)
        self.report.check("新令牌交账成功", code == 200, f"status={code}")

    # ---------------- R8 退避与死信 ----------------

    def r08_backoff(self) -> None:
        self.report.section("R8 失败退避与重试上限")
        queue = self.ensure_queue("rules.backoff", max_running=2, capacity=10)
        self.enqueue(queue, "flaky", max_attempts=2)

        code, job = self.claim(queue)
        self.fail(job, backoff_ms=400, reason="upstream 502")
        self.report.check("失败后进入退避",
                          self.status_total(queue, "retry_wait") == 1)
        code, _ = self.claim(queue)
        self.report.check("退避期内不可领取", code == 204, f"status={code}")

        time.sleep(0.55)
        code, retried = self.claim(queue)
        self.report.check("退避到期后重试", code == 200 and retried["attempts"] == 2,
                          f"attempts={retried.get('attempts') if retried else None}")
        self.fail(retried, reason="upstream 502 again")
        self.report.check("尝试次数耗尽进入死信",
                          self.status_total(queue, "dead") == 1)
        code, _ = self.claim(queue)
        self.report.check("死信不会被自动领取", code == 204, f"status={code}")

    # ---------------- R9 延期 ----------------

    def r09_defer(self) -> None:
        self.report.section("R9 延期重排不消耗尝试次数")
        queue = self.ensure_queue("rules.defer", max_running=2, capacity=10)
        self.enqueue(queue, "rate-limited", max_attempts=1)

        code, job = self.claim(queue)
        code, _ = self.defer(job, delay_ms=300, reason="429")
        self.report.check("延期成功", code == 200, f"status={code}")
        page = self.api("GET", f"/api/v1/jobs?queue={urllib.parse.quote(queue)}")[1]
        self.report.check("延期后尝试次数被退还（不会误判死信）",
                          page["jobs"][0]["attempts"] == 0,
                          f"attempts={page['jobs'][0]['attempts']}")
        code, _ = self.claim(queue)
        self.report.check("延期期间不可领取", code == 204, f"status={code}")
        time.sleep(0.4)
        code, again = self.claim(queue)
        self.report.check("延期到期后重新领取", code == 200 and again["attempts"] == 1,
                          f"attempts={again.get('attempts') if again else None}")
        self.complete(again)

    # ---------------- R10 死信重放 ----------------

    def r10_dead_retry(self) -> None:
        self.report.section("R10 死信重放")
        queue = self.ensure_queue("rules.dead", max_running=2, capacity=10)
        self.enqueue(queue, "poison", max_attempts=1)

        code, job = self.claim(queue)
        self.fail(job, reason="data corrupted")
        self.report.check("任务进入死信", self.status_total(queue, "dead") == 1)

        code, _ = self.api("POST", f"/api/v1/jobs/{job['id']}/retry")
        self.report.check("死信可人工重放", code == 200, f"status={code}")
        self.report.check("重放后回到排队且次数清零",
                          self.status_total(queue, "queued") == 1 and
                          self.api("GET", f"/api/v1/jobs?queue={urllib.parse.quote(queue)}")[1]["jobs"][0]["attempts"] == 0)
        code, again = self.claim(queue)
        self.complete(again)
        self.report.check("重放任务可以跑完", self.status_total(queue, "succeeded") == 1)

        code, body = self.api("POST", f"/api/v1/jobs/{job['id']}/retry")
        self.report.check("非死信任务不能重放",
                          code == 400 and body.get("code") == "invalid_request",
                          f"status={code}")
        code, _ = self.api("POST", "/api/v1/jobs/99999999/retry")
        self.report.check("不存在的任务重放返回 404", code == 404, f"status={code}")

    # ---------------- R11 换道 ----------------

    def r11_transfer(self) -> None:
        self.report.section("R11 换道语义")
        source = self.ensure_queue("rules.transfer.a", max_running=2, capacity=20)
        target = self.ensure_queue("rules.transfer.b", max_running=2, capacity=20)

        self.enqueue(source, "handoff-1", mutex=["site:beta"])
        code, job = self.claim(source)
        code, _ = self.transfer(job, target)
        self.report.check("换道成功", code == 200, f"status={code}")

        page = self.api("GET", f"/api/v1/jobs?queue={urllib.parse.quote(target)}")[1]
        moved = page["jobs"][0]
        self.report.check("换道后状态为 waiting_transfer 且无租约",
                          moved["status"] == "waiting_transfer" and
                          moved["lease_until"].startswith("0001"),
                          f"status={moved['status']} lease_until={moved['lease_until'][:10]}")
        self.report.check("换道重置尝试次数", moved["attempts"] == 0, f"attempts={moved['attempts']}")

        code, again = self.claim(target)
        self.report.check("目标队列领取后从 1 开始计次",
                          code == 200 and again["attempts"] == 1, f"attempts={again.get('attempts') if again else None}")
        code, body = self.transfer(again, target)
        self.report.check("不能换道到同一个队列",
                          code == 400 and body.get("code") == "invalid_request",
                          f"status={code}")
        code, _ = self.transfer(again, "no.such.queue")
        self.report.check("换道到不存在的队列返回 404", code == 404, f"status={code}")

        # 目标队列已有同幂等键的未结束任务时，换道会破坏"同键只留一条"
        self.complete(again)
        self.enqueue(source, "handoff-2", mutex=["site:beta"])
        code, moving = self.claim(source)
        self.report.check("准备一条待换道任务", code == 200, f"status={code}")
        self.enqueue(target, "handoff-2")  # 目标队列里同键任务保持活跃
        code, body = self.transfer(moving, target)
        self.report.check("目标队列同键冲突时拒绝换道",
                          code == 409 and body.get("code") == "dedupe_conflict",
                          f"status={code} code={body.get('code')}")
        self.complete(moving)

    # ---------------- R12 暂停/清空/删除 ----------------

    def r12_lifecycle(self) -> None:
        self.report.section("R12 暂停 / 清空 / 删除")
        queue = self.ensure_queue("rules.lifecycle", max_running=2, capacity=20)
        self.enqueue(queue, "keep-running", mutex=["site:gamma"])
        self.enqueue(queue, "drop-1")
        self.enqueue(queue, "drop-2")

        code, running = self.claim(queue)
        self.report.check("领取一条用于验证清空边界", code == 200)
        code, purged = self.api("POST", self.queue_path(queue, "/purge"))
        self.report.check("清空只删除等待中的任务",
                          code == 200 and purged["purged"] == 2, f"purged={purged.get('purged')}")
        self.report.check("运行中的任务不受清空影响",
                          self.status_total(queue, "running") == 1)

        code, body = self.api("DELETE", self.queue_path(queue))
        self.report.check("有运行任务时禁止直接删除",
                          code == 409 and body.get("code") == "queue_busy",
                          f"status={code} code={body.get('code')}")
        code, _ = self.api("DELETE", self.queue_path(queue, "?force=true"))
        self.report.check("force 删除成功", code == 200)
        code, body = self.api("GET", f"/api/v1/jobs?queue={urllib.parse.quote(queue)}")
        self.report.check("删除后队列不可见",
                          code == 404 and body.get("code") == "not_found", f"status={code}")

        # 强制删除必须释放互斥键，否则同站任务会被永久卡死
        other = self.ensure_queue("rules.lifecycle.b", max_running=2, capacity=10)
        self.enqueue(other, "after-delete", mutex=["site:gamma"])
        code, _ = self.claim(other)
        self.report.check("force 删除后互斥键已释放", code == 200, f"status={code}")

    # ---------------- R13 统计口径 ----------------

    def r13_stats(self) -> None:
        self.report.section("R13 统计口径与诊断")
        queue = self.ensure_queue("rules.stats", max_running=4, capacity=20)

        self.enqueue(queue, "s-queued")
        self.enqueue(queue, "s-running")
        self.enqueue(queue, "s-retry")
        self.enqueue(queue, "s-done")
        self.enqueue(queue, "s-dead", max_attempts=1)

        code, done = self.claim(queue)
        self.complete(done)
        code, retry = self.claim(queue)
        self.fail(retry, backoff_ms=5000)
        code, dead = self.claim(queue)
        self.fail(dead)

        stats = self.queue_stats(queue)
        expected = {
            "queued": self.status_total(queue, "queued"),
            "running": self.status_total(queue, "running"),
            "retry_wait": self.status_total(queue, "retry_wait"),
            "dead": self.status_total(queue, "dead"),
            "succeeded": self.status_total(queue, "succeeded"),
        }
        actual = {key: stats[key] for key in expected}
        self.report.check("队列统计与任务状态列表一致", actual == expected,
                          f"stats={actual} list={expected}")

        page = self.api("GET", f"/api/v1/jobs?queue={urllib.parse.quote(queue)}"
                               "&status=queued")[1]
        self.report.check("等待任务带有阻塞原因",
                          all(job["block_reason"] for job in page["jobs"]),
                          page["jobs"][0]["block_reason"] if page["jobs"] else "no rows")

    # ---------------- R14 分页过滤 ----------------

    def r14_paging(self) -> None:
        self.report.section("R14 列表分页与过滤")
        queue = self.ensure_queue("rules.paging", max_running=4, capacity=100)
        for index in range(25):
            self.enqueue(queue, f"page-{index:02d}", priority=index % 3)

        code, page = self.api("GET", f"/api/v1/jobs?queue={urllib.parse.quote(queue)}&limit=10")
        self.report.check("第一页返回 10 条且 total 正确",
                          code == 200 and page["total"] == 25 and len(page["jobs"]) == 10,
                          f"total={page['total']} rows={len(page['jobs'])}")
        code, tail = self.api("GET", f"/api/v1/jobs?queue={urllib.parse.quote(queue)}"
                                     "&limit=10&offset=20")
        self.report.check("偏移到最后一页返回 5 条", len(tail["jobs"]) == 5, f"rows={len(tail['jobs'])}")
        code, body = self.api("GET", "/api/v1/jobs?status=not-a-status")
        self.report.check("非法状态过滤返回 400",
                          code == 400 and body.get("code") == "invalid_request", f"status={code}")
        code, _ = self.api("GET", "/api/v1/jobs?queue=no.such.queue")
        self.report.check("未知队列过滤返回 404", code == 404, f"status={code}")

    # ---------------- R15 面板与协议 ----------------

    def r15_protocol(self) -> None:
        self.report.section("R15 面板与协议冒烟")
        code, html = self.client.text("/")
        self.report.check("控制台页面可打开", code == 200 and "LeaseQ" in html, f"status={code}")
        code, body = self.api("GET", "/api/v1/does-not-exist")
        self.report.check("未知路由返回 JSON 404",
                          code == 404 and body.get("code") == "not_found", f"status={code}")
        code, body = self.api("POST", "/api/v1/jobs", raw_body=b"{oops")
        self.report.check("非法 JSON 返回 400",
                          code == 400 and body.get("code") == "invalid_json", f"status={code}")
        code, body = self.api("POST", "/api/v1/jobs", {})
        self.report.check("缺少必填字段返回 400",
                          code == 400 and body.get("code") == "invalid_request", f"status={code}")
        code, body = self.api("POST", "/api/v1/jobs", {
            "queue_name": "no.such.queue", "dedupe_key": "x"})
        self.report.check("未知队列返回 404", code == 404, f"status={code}")

        oversized = {"queue_name": "rules.protocol", "payload": {"blob": "x" * (3 << 20)}}
        self.ensure_queue("rules.protocol", capacity=5)
        code, body = self.api("POST", "/api/v1/jobs", oversized)
        self.report.check("超过 2MiB 的请求体被拒绝",
                          code == 413 and body.get("code") == "payload_too_large",
                          f"status={code} code={body.get('code')}")

    # ---------------- R16 并发幂等 ----------------

    def r16_concurrent_dedupe(self) -> None:
        self.report.section("R16 并发幂等（40 个同键请求）")
        queue = self.ensure_queue("rules.dedupe.storm", max_running=4, capacity=100)
        ids: list[int] = []
        lock = threading.Lock()

        def worker() -> None:
            code, job = self.enqueue(queue, "same-business-key")
            if code == 201:
                with lock:
                    ids.append(job["id"])

        threads = [threading.Thread(target=worker) for _ in range(40)]
        for thread in threads:
            thread.start()
        for thread in threads:
            thread.join()

        self.report.check("40 个并发请求都成功", len(ids) == 40, f"ok={len(ids)}")
        self.report.check("并发同键只落一条任务", len(set(ids)) == 1, f"distinct={len(set(ids))}")
        self.report.check("数据库里确实只有一条", self.status_total(queue, "queued") == 1)

    # ---------------- R17 并发恰好一次 ----------------

    def r17_exactly_once(self) -> None:
        self.report.section("R17 并发恰好一次（600 条 / 16 worker）")
        queue = self.ensure_queue("rules.exactly-once", max_running=32, capacity=700)
        total = 600
        for index in range(total):
            self.enqueue(queue, f"eo-{index}", payload={"biz_id": index})

        lock = threading.Lock()
        seen: dict[int, int] = {}
        completed = 0
        failures: list[str] = []

        def worker() -> None:
            nonlocal completed
            while True:
                with lock:
                    if completed >= total:
                        return
                code, job = self.claim(queue)
                if code == 204:
                    time.sleep(0.001)
                    continue
                if code != 200:
                    with lock:
                        failures.append(f"claim {code}")
                    return
                with lock:
                    seen[job["id"]] = seen.get(job["id"], 0) + 1
                code, body = self.complete(job)
                if code != 200:
                    with lock:
                        failures.append(f"complete {code}: {body}")
                    continue
                with lock:
                    completed += 1

        threads = [threading.Thread(target=worker) for _ in range(16)]
        for thread in threads:
            thread.start()
        for thread in threads:
            thread.join(timeout=60)

        self.report.check("没有领取/交账错误", not failures, failures[0] if failures else "")
        self.report.check("600 条任务全部被领取", len(seen) == total, f"distinct={len(seen)}")
        self.report.check("没有任务被领取两次", all(count == 1 for count in seen.values()),
                          f"duplicates={sum(1 for count in seen.values() if count > 1)}")
        self.report.check("最终全部完成", self.status_total(queue, "succeeded") == total,
                          f"succeeded={self.status_total(queue, 'succeeded')}")

    # ---------------- 执行 ----------------

    def run(self, only: list[str] | None) -> int:
        rules = [
            ("R1", self.r01_dedupe),
            ("R2", self.r02_capacity),
            ("R3", self.r03_order),
            ("R4", self.r04_reserve),
            ("R5", self.r05_mutex),
            ("R6", self.r06_heartbeat),
            ("R7", self.r07_lease_expiry),
            ("R8", self.r08_backoff),
            ("R9", self.r09_defer),
            ("R10", self.r10_dead_retry),
            ("R11", self.r11_transfer),
            ("R12", self.r12_lifecycle),
            ("R13", self.r13_stats),
            ("R14", self.r14_paging),
            ("R15", self.r15_protocol),
            ("R16", self.r16_concurrent_dedupe),
            ("R17", self.r17_exactly_once),
        ]
        selected = [item for item in rules
                    if not only or any(item[0].lower() == tag.strip().lower() for tag in only)]

        started = time.time()
        self.cleanup()
        for name, rule in selected:
            try:
                rule()
            except Exception:
                print(red(f"\n{name} 执行异常："))
                traceback.print_exc()
                self.report.failed.append(f"{name} crashed")
        self.cleanup()

        print("\n" + "=" * 72)
        if self.report.failed:
            print(red(f"失败 {len(self.report.failed)} 项 / 通过 {self.report.passed} 项，"
                      f"耗时 {time.time() - started:.1f}s"))
            for name in self.report.failed:
                print(f"  - {name}")
            return 1
        print(green(f"全部通过：{self.report.passed} 项断言，{len(selected)} 条规则，"
                    f"耗时 {time.time() - started:.1f}s"))
        return 0

    def cleanup(self) -> None:
        code, data = self.api("GET", "/api/v1/queues")
        if code != 200:
            return
        for queue in data.get("queues", []):
            name = queue["config"]["name"]
            if name.startswith("rules."):
                self.api("DELETE", self.queue_path(name, "?force=true"))


def main() -> int:
    parser = argparse.ArgumentParser(description="LeaseQ 队列业务规则验收")
    parser.add_argument("--base-url", default="http://127.0.0.1:18500")
    parser.add_argument("--only", default="", help="只跑指定规则，如 R7,R11")
    args = parser.parse_args()

    client = Client(args.base_url)
    try:
        code, _ = client.call("GET", "/api/v1/queues")
    except Exception as exc:  # noqa: BLE001
        print(red(f"无法连接 {args.base_url}: {exc}"))
        print("请先启动 leaseqd，或用 run_tests.sh 自动拉起临时实例。")
        return 2
    if code != 200:
        print(red(f"{args.base_url}/api/v1/queues 返回 {code}"))
        return 2

    only = [tag for tag in args.only.split(",") if tag.strip()]
    print(f"LeaseQ 业务规则验收 -> {args.base_url}")
    print(dim("覆盖 17 条队列对外语义；每条规则互相独立，重复执行会自动清理 rules.* 队列。"))
    return BusinessRules(client).run(only)


if __name__ == "__main__":
    sys.exit(main())

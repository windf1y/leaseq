#!/usr/bin/env bash
# LeaseQ 一体化测试入口：
#   1) Go 单元测试（代码逻辑 / 内部不变量）
#   2) rules.py   队列业务规则验收（17 条对外语义）
#   3) load.py    可配置负载 + 故障注入 + 业务对账
#   4) pq         高并发生产者-消费者压测（默认 5 万条）
#
# 默认会编译并拉起一个临时 leaseqd（随机空闲端口），跑完自动清理。
#
#   bash run_tests.sh                     # 全量
#   bash run_tests.sh --race              # 单元测试加竞态检测
#   bash run_tests.sh --skip-unit         # 只跑业务层
#   bash run_tests.sh --skip-load         # 只跑规则验收，不做负载
#   bash run_tests.sh --pq-jobs 200000    # 10 万/20 万条生产者-消费者压测
#   bash run_tests.sh --jobs 20000 --workers 64 --queues 8
#   bash run_tests.sh --only R7,R11       # 只跑指定业务规则
#   bash run_tests.sh --keep              # 跑完保留实例和数据，打开面板看
#   bash run_tests.sh --base-url http://127.0.0.1:18500   # 对已有实例跑
set -euo pipefail

HERE="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
LEASEQ="$(cd "$HERE/.." && pwd)"

PORT=""
JOBS=5000
WORKERS=32
QUEUES=4
PQ_JOBS=50000
PQ_CONSUMERS=16
PQ_QUEUES=16
SKIP_UNIT=0
SKIP_LOAD=0
SKIP_PQ=0
RACE=0
BENCH=0
KEEP=0
ONLY_RULES=""
BASE_URL=""

usage() {
  sed -n '2,16p' "$0" | sed 's/^# \{0,1\}//'
}

while [[ $# -gt 0 ]]; do
  case "$1" in
    --skip-unit) SKIP_UNIT=1 ;;
    --skip-load) SKIP_LOAD=1 ;;
    --skip-pq) SKIP_PQ=1 ;;
    --pq-jobs) PQ_JOBS="${2:?}"; shift ;;
    --pq-queues) PQ_QUEUES="${2:?}"; shift ;;
    --consumers) PQ_CONSUMERS="${2:?}"; shift ;;
    --race) RACE=1 ;;
    --bench) BENCH=1 ;;
    --keep) KEEP=1 ;;
    --port) PORT="${2:?}"; shift ;;
    --jobs) JOBS="${2:?}"; shift ;;
    --workers) WORKERS="${2:?}"; shift ;;
    --queues) QUEUES="${2:?}"; shift ;;
    --only) ONLY_RULES="${2:?}"; shift ;;
    --base-url) BASE_URL="${2:?}"; shift ;;
    -h|--help) usage; exit 0 ;;
    *) echo "未知参数：$1"; echo; usage; exit 1 ;;
  esac
  shift
done

# ---- 找 go ----
GO="${GO:-}"
if [[ -z "$GO" ]]; then
  if command -v go >/dev/null 2>&1; then
    GO="$(command -v go)"
  else
    for candidate in /usr/local/go/bin/go "$HOME"/go/bin/go /opt/homebrew/bin/go; do
      if [[ -x "$candidate" ]]; then GO="$candidate"; break; fi
    done
  fi
fi
if [[ -z "$GO" ]]; then
  echo "找不到 go。请先 export GO=/path/to/go，例如："
  echo "  export GO=/usr/local/go/bin/go"
  exit 1
fi

WORK="$(mktemp -d -t leaseq-test-XXXXXX)"
DAEMON_PID=""
DAEMON_URL=""

cleanup() {
  if [[ -n "$DAEMON_PID" ]] && kill -0 "$DAEMON_PID" 2>/dev/null; then
    kill "$DAEMON_PID" 2>/dev/null || true
    wait "$DAEMON_PID" 2>/dev/null || true
  fi
  if [[ "$KEEP" != "1" ]]; then
    rm -rf "$WORK"
  fi
}
trap cleanup EXIT

step() {
  echo
  echo "=============================================================="
  echo "== $*"
  echo "=============================================================="
}

wait_ready() {
  python3 -c 'import sys, urllib.request; urllib.request.urlopen(sys.argv[1] + "/api/v1/queues", timeout=1).read()' "$DAEMON_URL" 2>/dev/null
}

# ---- 1. Go 单元测试 ----
if [[ "$SKIP_UNIT" != "1" ]]; then
  step "Go 代码测试（$("$GO" version | awk '{print $3}')）"
  ( cd "$LEASEQ" && "$GO" vet ./... )
  if [[ "$RACE" == "1" ]]; then
    ( cd "$LEASEQ" && "$GO" test ./... -count=1 -race )
  else
    ( cd "$LEASEQ" && "$GO" test ./... -count=1 )
  fi

  if [[ "$BENCH" == "1" ]]; then
    step "store 基准（1k/10k/50k 深度领取 + 入队 + 列表）"
    ( cd "$LEASEQ" && "$GO" test ./internal/store/memstore -run '^$' -bench . -benchtime 2000x )
  fi
fi

# ---- 2. 启动临时守护进程（或复用已有实例）----
if [[ -n "$BASE_URL" ]]; then
  DAEMON_URL="$BASE_URL"
  echo
  echo "使用已有实例：$DAEMON_URL"
else
  step "构建并启动 leaseqd"
  ( cd "$LEASEQ" && "$GO" build -o "$WORK/leaseqd" ./cmd/leaseqd )
  if [[ -z "$PORT" ]]; then
    PORT="$(python3 -c 'import socket; s=socket.socket(); s.bind(("127.0.0.1",0)); print(s.getsockname()[1]); s.close()')"
  fi
  DAEMON_URL="http://127.0.0.1:$PORT"
  "$WORK/leaseqd" -addr "127.0.0.1:$PORT" -retain 30m >"$WORK/leaseqd.log" 2>&1 &
  DAEMON_PID=$!

  ready=0
  for _ in $(seq 1 100); do
    if wait_ready; then ready=1; break; fi
    if ! kill -0 "$DAEMON_PID" 2>/dev/null; then break; fi
    sleep 0.1
  done
  if [[ "$ready" != "1" ]]; then
    echo "守护进程启动失败，日志："
    cat "$WORK/leaseqd.log" || true
    exit 1
  fi
  echo "leaseqd 已就绪：$DAEMON_URL（PID $DAEMON_PID，日志 $WORK/leaseqd.log）"
fi

# ---- 3. 业务规则验收 ----
step "业务规则验收（rules.py）"
RULES_ARGS=(--base-url "$DAEMON_URL")
if [[ -n "$ONLY_RULES" ]]; then
  RULES_ARGS+=(--only "$ONLY_RULES")
fi
python3 "$HERE/rules.py" "${RULES_ARGS[@]}"

# ---- 4. 负载对账 ----
if [[ "$SKIP_LOAD" != "1" ]]; then
  step "负载与故障注入对账（load.py）"
  LOAD_ARGS=(--base-url "$DAEMON_URL" --jobs "$JOBS" --workers "$WORKERS" --queues "$QUEUES")
  if [[ "$KEEP" == "1" ]]; then
    LOAD_ARGS+=(--keep-data)
  fi
  python3 "$HERE/load.py" "${LOAD_ARGS[@]}"
fi

# ---- 5. 高并发生产者-消费者 ----
if [[ "$SKIP_PQ" != "1" ]]; then
  step "高并发生产者-消费者（pq，$PQ_JOBS 条 / $PQ_CONSUMERS 消费者）"
  ( cd "$HERE/pq" && "$GO" build -buildvcs=false -o "$WORK/pq" . )
  PQ_ARGS=(-base "$DAEMON_URL" -jobs "$PQ_JOBS" -queues "$PQ_QUEUES"
           -producers 8 -consumers "$PQ_CONSUMERS")
  if [[ "$KEEP" == "1" ]]; then
    PQ_ARGS+=(-keep-data)
  fi
  "$WORK/pq" "${PQ_ARGS[@]}"
fi

echo
if [[ "$KEEP" == "1" ]]; then
  echo "已保留实例：$DAEMON_URL"
  echo "  面板：$DAEMON_URL/"
  echo "  停止：kill $DAEMON_PID"
  echo "  日志：$WORK/leaseqd.log"
else
  echo "全部测试通过。"
fi

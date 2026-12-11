package memstore_test

import (
	"context"
	"errors"
	"testing"

	"github.com/windf1y/leaseq/internal/store"
	"github.com/windf1y/leaseq/internal/store/memstore"
)

func TestQueueLifecycleAndCrossQueueHandoff(t *testing.T) {
	ctx := context.Background()
	s := memstore.New()

	// 1. 创建两条资源队列：HTTP 快车道 (并发 16) + Browser 重装道 (并发 2)
	_ = s.UpsertQueue(ctx, store.QueueConfig{Name: "page.http", MaxRunning: 16, Capacity: 100, LeaseMS: 60000, ReserveSlots: 1})
	_ = s.UpsertQueue(ctx, store.QueueConfig{Name: "page.browser", MaxRunning: 2, Capacity: 50, LeaseMS: 90000})

	// 2. 塞入同一个网站 (site:apnews) 的两个栏目任务
	job1, err := s.Enqueue(ctx, store.EnqueueRequest{
		QueueName: "page.http",
		DedupeKey: "entry:1",
		MutexKeys: []string{"site:apnews", "group:ap_cnn"},
		Payload:   []byte(`{"url":"https://apnews.com/hub/world"}`),
	})
	if err != nil {
		t.Fatalf("enqueue job1 failed: %v", err)
	}

	_, err = s.Enqueue(ctx, store.EnqueueRequest{
		QueueName: "page.http",
		DedupeKey: "entry:2",
		MutexKeys: []string{"site:apnews", "group:ap_cnn"},
		Payload:   []byte(`{"url":"https://apnews.com/hub/politics"}`),
	})
	if err != nil {
		t.Fatalf("enqueue job2 failed: %v", err)
	}

	// 3. 第一次从 page.http 抢单：成功领到 job1
	claimed1, err := s.Claim(ctx, "page.http")
	if err != nil || claimed1 == nil || claimed1.ID != job1.ID {
		t.Fatalf("expected job1 claimed, got %+v, err=%v", claimed1, err)
	}
	oldHTTPToken := claimed1.LeaseToken

	// 4. 立刻再派第二个 HTTP 工人去抢单：虽然并发有 16，但因为同站互斥 (site:apnews)，必须返回 nil！
	blockedClaim, _ := s.Claim(ctx, "page.http")
	if blockedClaim != nil {
		t.Fatalf("mutex failed! job2 should be blocked while job1 is running, got %+v", blockedClaim)
	}

	// 5. 防误删测试：job1 正在跑时直接销毁队列，必须被拦住
	if err := s.DeleteQueue(ctx, "page.http", false); !errors.Is(err, store.ErrQueueBusy) {
		t.Fatalf("expected ErrQueueBusy, got %v", err)
	}

	// 6. 模拟 job1 撞上 403 反爬盾：原地换道转入 page.browser 队列！
	if err := s.Transfer(ctx, claimed1.ID, oldHTTPToken, "page.browser"); err != nil {
		t.Fatalf("transfer failed: %v", err)
	}

	// 7. 关键验证：job1 正在等浏览器空位 (waiting_transfer) 期间，HTTP 队列依然不准把同站的 job2 派出去！
	stillBlocked, _ := s.Claim(ctx, "page.http")
	if stillBlocked != nil {
		t.Fatalf("mutex leaked during transfer! job2 should still wait, got %+v", stillBlocked)
	}

	// 8. 浏览器工人上线，从 page.browser 领走 job1（拿到全新的浏览器租约令牌）
	browserClaimed, err := s.Claim(ctx, "page.browser")
	if err != nil || browserClaimed == nil || browserClaimed.ID != job1.ID {
		t.Fatalf("browser claim failed: %+v, err=%v", browserClaimed, err)
	}

	// 9. Fencing 令牌防脑裂验证：假装刚才卡住的旧 HTTP 工人突然醒来想用旧令牌提交完成，必须被拒绝！
	if err := s.Complete(ctx, job1.ID, oldHTTPToken); !errors.Is(err, store.ErrLeaseInvalid) {
		t.Fatalf("fencing failed! old token should be rejected, got %v", err)
	}

	// 10. 浏览器工人用合法新令牌提交完工 -> 同站互斥锁正式释放！
	if err := s.Complete(ctx, job1.ID, browserClaimed.LeaseToken); err != nil {
		t.Fatalf("browser complete failed: %v", err)
	}

	// 11. 现在再去 page.http 抢单，job2 终于顺利解锁被领出！
	claimed2, err := s.Claim(ctx, "page.http")
	if err != nil || claimed2 == nil || claimed2.DedupeKey != "entry:2" {
		t.Fatalf("expected job2 unlocked and claimed, got %+v, err=%v", claimed2, err)
	}
}

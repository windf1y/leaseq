package main

import (
	"context"
	"flag"
	"log"
	"net/http"
	"os/signal"
	"syscall"
	"time"

	"github.com/windf1y/leaseq/internal/api"
	"github.com/windf1y/leaseq/internal/store"
	"github.com/windf1y/leaseq/internal/store/memstore"
)

func main() {
	addr := flag.String("addr", "127.0.0.1:18500", "HTTP 监听地址")
	maintainEvery := flag.Duration("maintain", 5*time.Second, "回收僵尸租约、清理已结束任务的间隔")
	retain := flag.Duration("retain", 15*time.Minute, "已结束任务在内存中的保留时长，0 表示立刻清理")
	flag.Parse()

	interval := *maintainEvery
	if interval <= 0 {
		interval = 5 * time.Second
	}
	retention := *retain
	if retention < 0 {
		retention = 0
	}

	st := memstore.New()

	// Ctrl+C / SIGTERM 触发优雅关机
	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()

	go maintain(ctx, st, interval, retention)

	httpSrv := &http.Server{
		Addr:              *addr,
		Handler:           api.NewServer(st),
		ReadHeaderTimeout: 5 * time.Second,
		ReadTimeout:       15 * time.Second,
		WriteTimeout:      30 * time.Second,
		IdleTimeout:       60 * time.Second,
	}

	go func() {
		log.Printf("LeaseQ 已启动: http://%s (控制台 /)", *addr)
		if err := httpSrv.ListenAndServe(); err != nil && err != http.ErrServerClosed {
			log.Fatalf("监听失败: %v", err)
		}
	}()

	<-ctx.Done()
	log.Println("正在优雅关闭...")
	shutdownCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if err := httpSrv.Shutdown(shutdownCtx); err != nil {
		log.Printf("关闭超时: %v", err)
	}
}

// maintain 周期性回收过期租约并清理已结束任务，保证长时间运行时内存有界。
func maintain(ctx context.Context, st store.Store, every, retention time.Duration) {
	ticker := time.NewTicker(every)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			reaped, _ := st.ReapExpiredLeases(ctx)
			pruned, _ := st.PruneFinished(ctx, time.Now().Add(-retention))
			if reaped > 0 || pruned > 0 {
				log.Printf("维护: 回收租约 %d 条, 清理已结束任务 %d 条", reaped, pruned)
			}
		}
	}
}

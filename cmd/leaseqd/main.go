package main

import (
	"context"
	"errors"
	"flag"
	"log/slog"
	"net"
	"net/http"
	"os"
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
	logLevel := flag.String("log-level", "info", "日志级别：debug/info/warn/error；debug 会打印每个 HTTP 请求")
	logFormat := flag.String("log-format", "text", "日志格式：text/json")
	flag.Parse()

	logger := newLogger(*logLevel, *logFormat)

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

	go maintain(ctx, st, interval, retention, logger)

	httpSrv := &http.Server{
		Handler:           api.NewServer(st, logger),
		ReadHeaderTimeout: 5 * time.Second,
		ReadTimeout:       15 * time.Second,
		WriteTimeout:      30 * time.Second,
		IdleTimeout:       60 * time.Second,
	}

	// 先自己监听，端口占用能作为一条明确的错误日志打出来，而不是只留一行 goroutine 栈。
	ln, err := net.Listen("tcp", *addr)
	if err != nil {
		logger.Error("监听失败", "addr", *addr, "err", err)
		os.Exit(1)
	}
	logger.Info("LeaseQ 已启动", "addr", "http://"+*addr, "log_level", *logLevel)

	go func() {
		if err := httpSrv.Serve(ln); err != nil && !errors.Is(err, http.ErrServerClosed) {
			logger.Error("HTTP 服务异常退出", "err", err)
		}
	}()

	<-ctx.Done()
	logger.Info("正在优雅关闭")

	shutdownCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if err := httpSrv.Shutdown(shutdownCtx); err != nil {
		logger.Warn("关闭超时", "err", err)
	}
}

// newLogger 构造标准库 slog：text 给人看，json 给采集器看。
// 级别写错时退回 info，不让一个拼写错误把服务挡在启动之前。
func newLogger(level, format string) *slog.Logger {
	var lvl slog.Level
	if err := lvl.UnmarshalText([]byte(level)); err != nil {
		lvl = slog.LevelInfo
	}
	opts := &slog.HandlerOptions{Level: lvl}
	if format == "json" {
		return slog.New(slog.NewJSONHandler(os.Stderr, opts))
	}
	return slog.New(slog.NewTextHandler(os.Stderr, opts))
}

// maintain 周期性回收过期租约并清理已结束任务，保证长时间运行时内存有界。
func maintain(ctx context.Context, st store.Store, every, retention time.Duration, logger *slog.Logger) {
	ticker := time.NewTicker(every)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			// 以前这里把错误丢了：回收失败会让僵尸任务一直占着互斥键，必须能看见。
			reaped, reapErr := st.ReapExpiredLeases(ctx)
			pruned, pruneErr := st.PruneFinished(ctx, time.Now().Add(-retention))
			if reapErr != nil || pruneErr != nil {
				logger.Warn("维护失败", "reap_err", reapErr, "prune_err", pruneErr)
			}
			if reaped > 0 || pruned > 0 {
				logger.Info("维护完成", "reaped", reaped, "pruned", pruned)
			}
		}
	}
}

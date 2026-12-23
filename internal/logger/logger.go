package logger

import (
	"fmt"
	"os"
	"time"

	"go.uber.org/zap"
	"go.uber.org/zap/zapcore"
)

// 默认输出 JSON，APP_ENV=dev 时开启控制台格式和 Debug 日志。
func New(component string) (*zap.Logger, error) {
	cfg := zap.NewProductionConfig()
	if os.Getenv("APP_ENV") == "dev" {
		cfg = zap.NewDevelopmentConfig()
		cfg.EncoderConfig.EncodeLevel = zapcore.CapitalColorLevelEncoder
	}
	cfg.EncoderConfig.EncodeTime = zapcore.ISO8601TimeEncoder
	cfg.Sampling = nil // 关闭日志采样

	return cfg.Build(zap.Fields(zap.String("component", component)))
}

// 创建带有房间和弹幕事件信息的日志对象
func ForEvent(
	layer string,
	roomID string,
	eventID string, // 同一条弹幕经过不同组件时共用的编号
) *zap.Logger {
	log := zap.L().Named(layer).With(zap.String("room_id", roomID))
	if eventID != "" {
		log = log.With(zap.String("event_id", eventID))
	}
	return log
}

// 统一管理程序启动、日志初始化、错误处理和退出
func Run(
	component string,
	run func() error,
	fields ...zap.Field,
) int {
	log, err := New(component)
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		return 1
	}

	log = log.With(fields...)

	defer log.Sync()

	restore := zap.ReplaceGlobals(log)
	defer restore()

	if err := run(); err != nil {
		log.Error(
			"进程异常退出",
			zap.String("event", "process.failed"),
			zap.Error(err),
		)
		return 1
	}

	return 0
}

// Debug 关闭时跳过逐条日志的 Named、With 和字段构造。
func DebugEnabled() bool { return zap.L().Core().Enabled(zap.DebugLevel) }

// StartThroughput 由进程入口调用一次。停机时等待最后一个窗口输出后再同步日志。
func StartThroughput(report func(seconds float64)) func() {
	stop, done := make(chan struct{}), make(chan struct{})
	last := time.Now()
	ticker := time.NewTicker(3 * time.Second)
	go func() {
		defer close(done)
		defer ticker.Stop()
		emit := func() {
			now := time.Now()
			if seconds := now.Sub(last).Seconds(); seconds > 0 {
				last = now
				report(seconds)
			}
		}
		for {
			select {
			case <-ticker.C:
				emit()
			case <-stop:
				emit()
				return
			}
		}
	}()
	return func() { close(stop); <-done }
}

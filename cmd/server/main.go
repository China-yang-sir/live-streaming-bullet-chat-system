package main

import (
	"context"
	"crypto/rand"
	"flag"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"

	"example.com/live-stream-danmaku/internal/api"
	"example.com/live-stream-danmaku/internal/infra"
	"example.com/live-stream-danmaku/internal/logger"
	"example.com/live-stream-danmaku/internal/service"
	"github.com/gin-gonic/gin"
	"go.uber.org/zap"
)

func main() {
	serverID := rand.Text()
	os.Exit(logger.Run("server", func() error { return run(serverID) }, zap.String("server_id", serverID)))
}

func run(serverID string) error {
	port := flag.String("port", "8080", "serve port")
	redisAddr := flag.String("redis", "127.0.0.1:6381", "redis address")
	kafkaAddr := flag.String("kafka", "127.0.0.1:9092", "kafka address")
	flag.Parse()

	ctx, stop := signal.NotifyContext(
		context.Background(),
		os.Interrupt,
		syscall.SIGTERM,
	)
	defer stop()

	bus, err := infra.NewRedisRoomBus(ctx, *redisAddr, serverID)
	if err != nil {
		return err
	}
	defer bus.Close()

	// 初始化 Kafka 异步生产者
	producer, err := infra.NewKafkaProducer(*kafkaAddr)
	if err != nil {
		return err
	}
	defer producer.Close()

	// HTTP 和 WebSocket 共用业务层。只有 cmd/consumer 负责将弹幕写入 MySQL。
	svc := service.NewDanmakuService(ctx, bus, producer)
	defer svc.Close()

	// 在入口一次完成路由装配。
	h := api.NewChatHandler(svc)
	gin.SetMode(gin.ReleaseMode)
	router := gin.New()
	router.Use(gin.CustomRecoveryWithWriter(nil, func(c *gin.Context, _ any) {
		zap.L().Error("请求处理异常", zap.String("event", "http.panic"), zap.String("path", c.FullPath()), zap.Stack("stack"))
		c.AbortWithStatus(http.StatusInternalServerError)
	}))
	router.GET("/healthz", func(c *gin.Context) {
		c.String(http.StatusOK, "ok\n")
	})
	router.POST("/danmaku", h.Danmaku)
	router.GET("/ws", h.ConnectWebSocket)

	// 创建 HTTP 服务器
	srv := &http.Server{
		Addr:    "127.0.0.1:" + *port,
		Handler: router,
	}
	errCh := make(chan error, 1)
	zap.L().Info("启动监听", zap.String("event", "server.starting"), zap.String("address", srv.Addr))
	go func() {
		errCh <- srv.ListenAndServe()
	}()
	// 等待服务器异常或者退出信号
	select {
	case err := <-errCh:
		return err
	case <-ctx.Done():
		zap.L().Info("准备关闭服务", zap.String("event", "server.stopping"))
		shutdownCtx, cancel := context.WithTimeout(
			context.Background(),
			5*time.Second,
		)
		defer cancel()

		return srv.Shutdown(shutdownCtx)
	}
}

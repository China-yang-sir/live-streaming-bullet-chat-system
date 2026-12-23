package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"os"
	"os/signal"
	"syscall"
	"time"

	"example.com/live-stream-danmaku/internal/consumer"
	"example.com/live-stream-danmaku/internal/infra"
	"example.com/live-stream-danmaku/internal/logger"
	"github.com/IBM/sarama"
	"go.uber.org/zap"
	"gorm.io/gorm"
)

func main() {
	os.Exit(logger.Run("consumer", run))
}

func run() error {
	addr := flag.String("kafka", "127.0.0.1:9092", "Kafka 地址")
	groupID := flag.String("group", "KafkaConsumerGroupID", "消费者组 ID")
	batch := flag.Int("batch", 100, "每个分区的批量条数")
	interval := flag.Duration("interval", time.Second, "定时写入间隔")
	flag.Parse()

	dsn := os.Getenv("MYSQL_DSN")
	if dsn == "" {
		// 默认连接 docker-compose.yaml 中的本地开发库。
		dsn = "root:root@tcp(127.0.0.1:3307)/danmaku_db?charset=utf8mb4&parseTime=True&loc=UTC"
	}
	if *batch <= 0 || *interval <= 0 {
		return fmt.Errorf("batch 和 interval 必须大于 0")
	}

	if *addr == "" || *groupID == "" {
		return fmt.Errorf("kafka 和 group 不能为空")
	}
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	var db *gorm.DB
	err := retry(ctx, "mysql.open", infra.IsTransientDBError, func() error {
		var err error
		db, err = infra.OpenDB(dsn)
		return err
	})
	if err != nil || db == nil {
		return err
	}
	defer infra.CloseDB(db)

	handler := consumer.NewDanmakuHandler(db, *batch, *interval)
	stopThroughput := handler.StartThroughput()
	defer stopThroughput()

	topics := []string{infra.DanmakuTopic}
	zap.L().Info("开始消费弹幕",
		zap.String("event", "consumer.started"),
		zap.String("group", *groupID),
		zap.String("topic", infra.DanmakuTopic),
		zap.Int("batch_size", *batch),
		zap.Duration("interval", *interval),
	)

	return retry(ctx, "kafka.consume", retryableKafka, func() error {
		group, err := infra.InitKafkaConsumerGroup([]string{*addr}, *groupID)
		if err != nil {
			return err
		}
		defer group.Close()
		// 正常重平衡复用消费者组。出错后释放旧组，退避并重新连接。
		for ctx.Err() == nil {
			if err := group.Consume(ctx, topics, handler); err != nil {
				return err
			}
		}
		return nil
	})
}

func retryableKafka(err error) bool {
	var configErr sarama.ConfigurationError
	return !errors.As(err, &configErr) && !errors.Is(err, sarama.ErrGroupAuthorizationFailed) &&
		!errors.Is(err, sarama.ErrTopicAuthorizationFailed) && !errors.Is(err, sarama.ErrClusterAuthorizationFailed)
}

// retry 用于启动和消费会话恢复。配置错误直接报告，避免无意义的重试。
func retry(ctx context.Context, stage string, retryable func(error) bool, run func() error) error {
	for delay := time.Second; ctx.Err() == nil; delay = min(2*delay, 30*time.Second) {
		err := run()
		if err == nil || ctx.Err() != nil {
			return nil
		}
		if !retryable(err) {
			return fmt.Errorf("%s 失败 (%T)，请检查配置、权限和表结构", stage, err)
		}
		zap.L().Error("依赖暂不可用，等待重新连接", zap.String("event", "consumer.reconnecting"),
			zap.String("stage", stage), zap.Duration("delay", delay), zap.String("error_type", fmt.Sprintf("%T", err)))
		select {
		case <-ctx.Done():
			return nil
		case <-time.After(delay):
		}
	}
	return nil
}

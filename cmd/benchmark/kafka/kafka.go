// 使用项目的生产者发送指定条数的测试弹幕，计时包含关闭时等待投递的时间。
package main

import (
	"context"
	"flag"
	"fmt"
	"os"
	"time"

	"example.com/live-stream-danmaku/internal/infra"
	"example.com/live-stream-danmaku/internal/logger"
	"example.com/live-stream-danmaku/internal/model"
	"go.uber.org/zap"
)

func main() { os.Exit(logger.Run("benchmark/kafka", run)) }

func run() error {
	addr := flag.String("kafka", "127.0.0.1:9092", "Kafka 地址")
	n := flag.Int("n", 0, "发送的测试弹幕条数，默认不发送")
	flag.Parse()
	if *n <= 0 {
		flag.Usage()
		return nil
	}
	producer, err := infra.NewKafkaProducer(*addr)
	if err != nil {
		return err
	}
	start := time.Now()
	room := fmt.Sprintf("bench-%d", start.UnixMicro())
	var accepted int
	for i := 0; i < *n; i++ {
		m := model.NewDanmaku(room, 7, fmt.Sprintf("bench-%d", i+1))
		if err := producer.Enqueue(context.Background(), m); err != nil {
			logger.ForEvent("benchmark", room, m.EventID).Error("入队失败", zap.String("event", "kafka.enqueue_failed"), zap.Error(err))
			break
		}
		accepted++
	}
	producer.Close()
	zap.L().Info("发送统计", zap.String("event", "benchmark.finished"), zap.String("room_id", room), zap.Int("accepted", accepted), zap.Int("planned", *n), zap.Duration("duration", time.Since(start)))
	if accepted != *n {
		return fmt.Errorf("仅入队 %d/%d", accepted, *n)
	}
	return nil
}

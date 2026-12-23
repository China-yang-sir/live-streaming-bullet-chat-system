package infra

import (
	"context"
	"encoding/json"
	"fmt"
	"sync"
	"time"

	"example.com/live-stream-danmaku/internal/logger"
	"example.com/live-stream-danmaku/internal/model"
	"github.com/IBM/sarama"
	"go.uber.org/zap"
)

// kafka 中用于保存弹幕的 Topic
const DanmakuTopic = "danmaku_save_topic"

// 用于异步错误回调, 不保留弹幕正文
type DeliveryMeta struct{ RoomID, EventID string }

// 负责管理 Kafka 异步生产者
type KafkaProducer struct {
	mu   sync.RWMutex
	p    sarama.AsyncProducer
	done chan struct{}
}

// 创建 Kafka 异步生产者
func NewKafkaProducer(addr string) (*KafkaProducer, error) {
	cfg := sarama.NewConfig()                            // 创建 kafka 配置
	cfg.Version = sarama.V4_0_0_0                        // 指定 kafka 协议版本
	cfg.Producer.RequiredAcks = sarama.WaitForAll        // 等待同步副本确认消息
	cfg.Producer.Partitioner = sarama.NewHashPartitioner // 根据消息 key(roomID) 计算分区

	// 开启错误返回, 关闭成功返回
	cfg.Producer.Return.Errors = true
	cfg.Producer.Return.Successes = false

	p, err := sarama.NewAsyncProducer(
		[]string{addr},
		cfg,
	)
	if err != nil {
		return nil, fmt.Errorf("创建 Kafka 生产者: %w", err)
	}
	k := &KafkaProducer{
		p:    p,
		done: make(chan struct{}),
	}
	// 启动独立的协程, 持续接收生产错误
	go func() {
		defer close(k.done)

		for e := range p.Errors() {
			var meta DeliveryMeta
			if e.Msg != nil {
				meta, _ = e.Msg.Metadata.(DeliveryMeta)
			}
			logger.ForEvent("infra.kafka", meta.RoomID, meta.EventID).Error("Kafka 异步投递失败",
				zap.String("event", "kafka.delivery_failed"), zap.String("topic", DanmakuTopic), zap.Error(e.Err))
		}
	}()

	return k, nil
}

// 将一条弹幕交给 Kafka 异步生产者
func (k *KafkaProducer) Enqueue(
	ctx context.Context,
	msg model.DanmakuMessage,
) error {
	body, err := json.Marshal(msg)
	if err != nil {
		return fmt.Errorf("结构体转换失败: %w", err)
	}
	return k.EnqueueJSON(ctx, DeliveryMeta{RoomID: msg.RoomID, EventID: msg.EventID}, body)
}

// EnqueueJSON 异步发送已编码的弹幕正文。调用后不能再修改 body。
func (k *KafkaProducer) EnqueueJSON(ctx context.Context, meta DeliveryMeta, body json.RawMessage) error {
	record := &sarama.ProducerMessage{
		Topic:    DanmakuTopic,
		Metadata: meta,
		Key:      sarama.StringEncoder(meta.RoomID),
		Value:    sarama.ByteEncoder(body),
	}
	// 防止发送消息时生产者被其他的 Goroutine 关闭
	k.mu.RLock()
	defer k.mu.RUnlock()

	if k.p == nil {
		return fmt.Errorf("Kafka 生产者已关闭")
	}

	ctx, cancel := context.WithTimeout(
		ctx,
		100*time.Millisecond,
	)
	defer cancel()

	if err := ctx.Err(); err != nil {
		return err
	}

	select {
	case k.p.Input() <- record:
		return nil
	case <-ctx.Done():
		return fmt.Errorf("Kafka 入队失败: %w", ctx.Err())
	}
}

// 关闭 Kafka 生产者
func (k *KafkaProducer) Close() {

	k.mu.Lock()

	if k.p != nil {
		k.p.AsyncClose()
		k.p = nil
	}
	k.mu.Unlock()

	<-k.done
}

// 初始化 Kafka 消费者组
func InitKafkaConsumerGroup(
	brokers []string,
	groupID string,
) (sarama.ConsumerGroup, error) {
	cfg := sarama.NewConfig()                              // 创建 Kafka 配置
	cfg.Version = sarama.V4_0_0_0                          // 设置 Kafka 协议版本
	cfg.Consumer.Offsets.Initial = sarama.OffsetOldest     // 首次消费时, 从最早的可用消息开始读取
	cfg.Consumer.Offsets.AutoCommit.Enable = true          // 开启自动提交已经标记的消费进度
	cfg.Consumer.Offsets.AutoCommit.Interval = time.Second // 设置消费进度提交间隔
	cfg.Consumer.Return.Errors = true                      // 开启消费者错误返回

	group, err := sarama.NewConsumerGroup(brokers, groupID, cfg)
	if err != nil {
		return nil, fmt.Errorf("创建消费者组 %s: %w", groupID, err)
	}
	// 启动独立协程, 持续监听消费者错误
	go func() {
		for err := range group.Errors() {
			zap.L().Named("infra.kafka").Error("消费者组异常",
				zap.String("event", "kafka.group_error"),
				zap.String("group", groupID),
				zap.Error(err),
			)
		}
	}()

	return group, nil
}

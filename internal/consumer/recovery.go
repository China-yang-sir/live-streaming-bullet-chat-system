package consumer

import (
	"context"
	"fmt"
	"time"

	"example.com/live-stream-danmaku/internal/infra"
	"example.com/live-stream-danmaku/internal/model"
	"github.com/IBM/sarama"
	"go.uber.org/zap"
)

// persist 运行在当前分区的 ConsumeClaim 内，等待期间不读下一条，也不取消其他分区。
func (h *DanmakuHandler) persist(
	ctx context.Context,
	m *sarama.ConsumerMessage,
	operation string,
	ending bool,
	write func(context.Context) error,
) error {
	const probeInterval = 30 * time.Second
	for failures := 0; ; failures++ {
		attempt := ctx
		if ending {
			// 退出或重平衡只尝试一次尾批，底层写入仍有 5 秒上限。
			attempt = context.WithoutCancel(ctx)
		} else if ctx.Err() != nil {
			return ctx.Err()
		}
		err := write(attempt)
		if err == nil {
			if failures > 0 {
				zap.L().Named("consumer").Info("分区写入已恢复", zap.String("event", "mysql.recovered"),
					zap.String("operation", operation), zap.String("topic", m.Topic),
					zap.Int32("partition", m.Partition), zap.Int64("offset", m.Offset), zap.Int("retries", failures))
			}
			return nil
		}
		if ending {
			return fmt.Errorf("尾批写入失败: topic=%s partition=%d offset=%d (%T)", m.Topic, m.Partition, m.Offset, err)
		}
		if ctx.Err() != nil {
			return ctx.Err()
		}

		// 写库错误无法证明消息有问题。短重试耗尽后保留原批次，低频探测至恢复。
		delay := probeInterval
		log := zap.L().Named("consumer").With(
			zap.String("operation", operation), zap.String("topic", m.Topic),
			zap.Int32("partition", m.Partition), zap.Int64("offset", m.Offset),
			zap.Int("failures", failures+1), zap.String("error_type", fmt.Sprintf("%T", err)))
		if failures < 3 && infra.IsTransientDBError(err) {
			delay = 500 * time.Millisecond << failures
			log.Warn("写入暂时失败，等待重试", zap.String("event", "mysql.retry"), zap.Duration("delay", delay))
		} else {
			log.Error("暂停处理当前分区，等待存储恢复", zap.String("event", "mysql.partition_paused"),
				zap.Duration("delay", delay))
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(delay):
			h.retries.Add(1)
		}
	}
}

func (h *DanmakuHandler) isolate(session sarama.ConsumerGroupSession, m *sarama.ConsumerMessage, reason string) error {
	log := zap.L().Named("consumer").With(zap.String("topic", m.Topic), zap.Int32("partition", m.Partition),
		zap.Int64("offset", m.Offset), zap.String("reason", reason))
	log.Warn("弹幕无法解析或校验失败", zap.String("event", "kafka.decode_failed"))
	record := model.QuarantinedMessage{
		Topic: m.Topic, PartitionID: m.Partition, KafkaOffset: m.Offset,
		RecordKey: m.Key, Payload: m.Value, Reason: reason, CreatedAt: time.Now().UTC(),
	}
	if err := h.persist(session.Context(), m, "quarantine", false, func(ctx context.Context) error {
		return h.quarantine(ctx, record)
	}); err != nil {
		return err
	}
	session.MarkMessage(m, "")
	h.quarantined.Add(1)
	log.Info("已确认异常消息隔离并标记进度", zap.String("event", "kafka.quarantined"))
	return nil
}

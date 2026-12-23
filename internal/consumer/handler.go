package consumer

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"sync/atomic"
	"time"
	"unicode/utf8"

	"example.com/live-stream-danmaku/internal/infra"
	"example.com/live-stream-danmaku/internal/logger"
	"example.com/live-stream-danmaku/internal/model"
	"github.com/IBM/sarama"
	"go.uber.org/zap"
	"gorm.io/gorm"
)

// 负责消费 Kafka 弹幕消息
type DanmakuHandler struct {
	saveBatch                  func(context.Context, []model.DanmakuMessage) (int64, error)
	quarantine                 func(context.Context, model.QuarantinedMessage) error
	batchSize                  int
	interval                   time.Duration
	decoded, saved, duplicates atomic.Uint64
	batches, failedBatches     atomic.Uint64
	quarantined, retries       atomic.Uint64
}

var _ sarama.ConsumerGroupHandler = (*DanmakuHandler)(nil)

// 创建弹幕消费者处理对象
func NewDanmakuHandler(
	db *gorm.DB,
	batchSize int,
	interval time.Duration,
) *DanmakuHandler {
	return &DanmakuHandler{
		saveBatch: func(ctx context.Context, rows []model.DanmakuMessage) (int64, error) {
			return infra.SaveBatch(ctx, db, rows)
		},
		quarantine: func(ctx context.Context, record model.QuarantinedMessage) error {
			return infra.Quarantine(ctx, db, record)
		},
		batchSize: batchSize,
		interval:  interval,
	}
}

// 消费会话开始时执行
func (h *DanmakuHandler) Setup(s sarama.ConsumerGroupSession) error {
	zap.L().Named("consumer").Info("分区已分配",
		zap.String("event", "kafka.session_started"),
		zap.Int32("generation", s.GenerationID()),
		zap.Any("claims", s.Claims()),
	)
	return nil
}

// 消费会话结束时执行
func (h *DanmakuHandler) Cleanup(s sarama.ConsumerGroupSession) error {
	zap.L().Named("consumer").Info("消费会话结束",
		zap.String("event", "kafka.session_ended"),
		zap.Int32("generation", s.GenerationID()),
	)
	return nil
}

// 错误码会写入隔离表和日志，不传递可能包含原文的 JSON 解析错误。
func decodeRecord(value []byte) (model.DanmakuMessage, error) {
	var msg model.DanmakuMessage
	if !utf8.Valid(value) {
		return model.DanmakuMessage{}, errors.New("invalid_utf8")
	}
	if err := json.Unmarshal(value, &msg); err != nil {
		return model.DanmakuMessage{}, errors.New("invalid_json_or_type")
	}
	if strings.TrimSpace(msg.RoomID) == "" || msg.UserID == 0 || strings.TrimSpace(msg.Content) == "" {
		return model.DanmakuMessage{}, errors.New("missing_fields")
	}
	if len(msg.RoomID) > 65535 { // MySQL TEXT 的字节上限
		return model.DanmakuMessage{}, errors.New("room_id_too_long")
	}
	if msg.EventID != "" && !model.ValidEventID(msg.EventID) {
		return model.DanmakuMessage{}, errors.New("invalid_event_id")
	}
	msg.SendTime = msg.SendTime.UTC().Truncate(time.Microsecond)
	if msg.SendTime.Year() < 1000 || msg.SendTime.Year() > 9999 {
		return model.DanmakuMessage{}, errors.New("invalid_send_time")
	}
	return msg, nil
}

// 持续消费 Kafka 分区中的弹幕消息
func (h *DanmakuHandler) ConsumeClaim(
	session sarama.ConsumerGroupSession,
	claim sarama.ConsumerGroupClaim,
) error {
	// 获取当前消费会话的 Context
	ctx := session.Context()
	ticker := time.NewTicker(h.interval)
	defer ticker.Stop()

	rows := make(
		[]model.DanmakuMessage,
		0,
		h.batchSize,
	)
	// 保存当前批次的最后一条 Kafka 消息
	var last *sarama.ConsumerMessage

	flush := func(reason string) error {
		if len(rows) == 0 {
			return nil
		}

		// 会话结束时也保存尾批，写库超时由 SaveBatch 控制。
		start := time.Now()
		var inserted int64
		ending := reason == "partition_end" || reason == "session_end"
		err := h.persist(ctx, last, "batch", ending, func(attempt context.Context) error {
			var writeErr error
			inserted, writeErr = h.saveBatch(attempt, rows)
			return writeErr
		})
		fields := []zap.Field{
			zap.String("topic", last.Topic),
			zap.Int32("partition", last.Partition),
			zap.Int64("last_offset", last.Offset),
			zap.Int("rows", len(rows)),
			zap.String("reason", reason),
			zap.Duration("duration", time.Since(start)),
		}
		if err != nil {
			h.failedBatches.Add(1)
			// 一批只记录一次，不输出含 SQL 或弹幕正文的原始错误。
			zap.L().Named("consumer").Error("批量写入失败", append(fields,
				zap.String("event", "mysql.save_failed"), zap.String("error_type", fmt.Sprintf("%T", err)))...)
			return err
		}
		duplicates := int64(len(rows)) - inserted
		h.saved.Add(uint64(inserted))
		h.duplicates.Add(uint64(duplicates))
		h.batches.Add(1)
		if logger.DebugEnabled() {
			for _, row := range rows {
				logger.ForEvent("consumer", row.RoomID, row.EventID).Debug("已确认事件入库",
					zap.String("event", "mysql.saved"), zap.Uint64("user_id", row.UserID))
			}
		}

		// 整批成功（含全部为重放的批次）才标记进度。实际提交仍由 Sarama 完成。
		session.MarkMessage(last, "")
		zap.L().Named("consumer").Info("批量入库已确认，消费进度已标记",
			append(fields, zap.String("event", "kafka.offset_marked"),
				zap.Int64("inserted", inserted), zap.Int64("duplicates", duplicates))...)
		clear(rows)
		rows = rows[:0]
		last = nil
		return nil
	}
	// 持续监听 Kafka 消息、定时器和退出信号
	for {
		select {
		// 消费会话结束
		case <-ctx.Done():
			return flush("session_end")
		case <-ticker.C:
			if err := flush("interval"); err != nil {
				return err
			}
		case m, ok := <-claim.Messages():
			if !ok || ctx.Err() != nil {
				return flush("partition_end")
			}
			row, err := decodeRecord(m.Value)
			if err != nil {
				// 标记后面的位点会同时确认前面的消息，必须先保存所有正常记录。
				if flushErr := flush("before_quarantine"); flushErr != nil {
					return flushErr
				}
				if quarantineErr := h.isolate(session, m, err.Error()); quarantineErr != nil {
					return quarantineErr
				}
				continue
			}
			h.decoded.Add(1)
			if row.EventID == "" {
				// 兼容没有事件编号的历史消息。
				row.EventID = fmt.Sprintf("kafka:%s:%d:%d", m.Topic, m.Partition, m.Offset)
			}
			if logger.DebugEnabled() {
				logger.ForEvent("consumer", row.RoomID, row.EventID).Debug("收到 Kafka 弹幕",
					zap.String("event", "kafka.received"),
					zap.String("topic", m.Topic),
					zap.Int32("partition", m.Partition),
					zap.Int64("offset", m.Offset),
					zap.Uint64("user_id", row.UserID))
			}
			rows = append(rows, row) // 追加弹幕
			last = m                 // 更新当前批次最后一条 Kafka 消息

			// 判断是否达到批量写入数量
			if len(rows) >= h.batchSize {
				if err := flush("batch_full"); err != nil {
					return err
				}
			}
		}
	}
}

// StartThroughput 跨分区汇总，在消费者进程启动一次，重平衡不重置计数。
func (h *DanmakuHandler) StartThroughput() func() {
	log := zap.L().Named("consumer")
	var decoded, saved, duplicates, batches, failed uint64
	var quarantined, retries uint64
	return logger.StartThroughput(func(seconds float64) {
		d, s, dup := h.decoded.Load(), h.saved.Load(), h.duplicates.Load()
		b, f := h.batches.Load(), h.failedBatches.Load()
		q, r := h.quarantined.Load(), h.retries.Load()
		if d == decoded && s == saved && dup == duplicates && b == batches && f == failed && q == quarantined && r == retries {
			return
		}
		log.Info("消费与入库统计",
			zap.String("event", "consumer.throughput"),
			zap.Float64("window_seconds", seconds),
			zap.Float64("decoded_qps", float64(d-decoded)/seconds),
			zap.Float64("saved_qps", float64(s-saved)/seconds),
			zap.Uint64("rows", s-saved),
			zap.Uint64("duplicates", dup-duplicates),
			zap.Uint64("quarantined", q-quarantined),
			zap.Uint64("db_retries", r-retries),
			zap.Uint64("batches", b-batches),
			zap.Uint64("failed_batches", f-failed))
		decoded, saved, duplicates, batches, failed = d, s, dup, b, f
		quarantined, retries = q, r
	})
}

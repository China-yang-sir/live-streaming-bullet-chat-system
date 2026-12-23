package service

import (
	"context"
	"crypto/rand"
	"encoding/json"
	"fmt"
	"sync"
	"time"

	"example.com/live-stream-danmaku/internal/infra"
	"example.com/live-stream-danmaku/internal/logger"
	"example.com/live-stream-danmaku/internal/model"
	"example.com/live-stream-danmaku/internal/ws"
	"github.com/gorilla/websocket"
	"go.uber.org/zap"
)

// likeBatch 只属于统计任务。Redis 上报失败时保留编号与增量，供下一轮重试。
type likeBatch struct {
	id    string
	count int64
}

// 接收用户的消息
type DanmakuService struct {
	bus          *infra.RedisRoomBus
	producer     *infra.KafkaProducer
	likesMu      sync.Mutex           // 保护待提交的点赞和停止状态
	pendingLikes map[string]int64     // 保存各房间未提交给 Redis 的点赞增量
	batches      map[string]likeBatch // 仅由统计协程读写，失败时保留原批次
	stopStats    func()
	stopping     bool // 统计服务是否关闭
}

// 记录 Redis 和 Kafka 各自的处理结果
type Delivery struct {
	model.DanmakuMessage
	RedisPublished bool `json:"redis_published"` // 表示 Redis 发布调用是否成功
	KafkaEnqueued  bool `json:"kafka_enqueued"`  //	表示 Kafka 生产者是否已经接收这条消息
}

// NewDanmakuService 启动房间统计，使用完毕后调用 Close 等待最后一次上报。
func NewDanmakuService(
	ctx context.Context,
	bus *infra.RedisRoomBus,
	producer *infra.KafkaProducer,
) *DanmakuService {
	s := &DanmakuService{
		bus:          bus,
		producer:     producer,
		pendingLikes: make(map[string]int64),
		batches:      make(map[string]likeBatch),
	}
	s.startStats(ctx)
	return s
}

// Close 停止统计并等待上报结束。Redis 和 Kafka 由调用方关闭。
func (s *DanmakuService) Close() {
	s.stopStats()
}

// RoomManager 返回 WebSocket 连接、订阅广播和统计共用的房间管理器。
func (s *DanmakuService) RoomManager() *ws.Manager { return s.bus.RoomManager() }

// 累加点赞数
func (s *DanmakuService) AddLike(roomID string, count int32) error {
	const maxLikesPerPacket = 100
	if count <= 0 || count > maxLikesPerPacket {
		return fmt.Errorf("单次点赞数量须在 1 到 %d 之间", maxLikesPerPacket)
	}
	s.likesMu.Lock()
	defer s.likesMu.Unlock()
	if s.stopping {
		return fmt.Errorf("统计服务正在关闭")
	}
	s.pendingLikes[roomID] += int64(count)
	return nil
}

func encodePacket(
	roomID string,
	packetType int,
	body json.RawMessage,
) (ws.Frame, error) {
	raw, err := json.Marshal(model.WsPacket{
		RoomID: roomID,
		Type:   packetType,
		Data:   body,
	})
	if err != nil {
		return ws.Frame{},
			fmt.Errorf("编码 WebSocket 消息包: %w", err)
	}

	return ws.Frame{
		MessageType: websocket.TextMessage,
		Content:     raw,
	}, nil
}

// 处理消息的实时广播和异步存储
func (s *DanmakuService) HandleDanmaku(
	ctx context.Context,
	msg model.DanmakuMessage,
) (Delivery, error) {
	eventLog := func() *zap.Logger {
		return logger.ForEvent("service", msg.RoomID, msg.EventID).With(zap.Uint64("user_id", msg.UserID))
	}
	debug := logger.DebugEnabled()

	// WebSocket 封包和 Kafka 记录共用同一份只读 JSON 正文。
	body, err := json.Marshal(msg)
	if err != nil {
		eventLog().Error("弹幕编码失败", zap.String("event", "danmaku.encode_failed"), zap.Error(err))
		return Delivery{DanmakuMessage: msg}, fmt.Errorf("编码弹幕正文: %w", err)
	}

	// 实时广播
	packet, pubErr := encodePacket(msg.RoomID, model.TypeDanmaku, body)
	if pubErr == nil {
		packet.EventID = msg.EventID
		pubErr = s.bus.Publish(ctx, msg.RoomID, packet)
	}
	if pubErr != nil {
		eventLog().Error("实时发布失败", zap.String("event", "redis.publish_failed"), zap.Error(pubErr))
	} else if debug {
		eventLog().Debug("已发布到房间频道", zap.String("event", "redis.published"))
	}

	// 异步存储
	meta := infra.DeliveryMeta{RoomID: msg.RoomID, EventID: msg.EventID}
	queueErr := s.producer.EnqueueJSON(context.WithoutCancel(ctx), meta, body)
	if queueErr != nil {
		eventLog().Error("生产者入队失败", zap.String("event", "kafka.enqueue_failed"), zap.Error(queueErr))
	} else if debug {
		eventLog().Debug("已进入生产者队列", zap.String("event", "kafka.enqueued"))
	}

	result := Delivery{DanmakuMessage: msg, RedisPublished: pubErr == nil, KafkaEnqueued: queueErr == nil}
	if pubErr != nil || queueErr != nil {
		return result, fmt.Errorf("Redis 发布: %v, Kafka 入队: %v", pubErr, queueErr)
	}

	return result, nil
}

const (
	statsInterval = 3 * time.Second               // 每隔 3 秒执行一次统计任务
	heartbeatTTL  = 2*statsInterval + time.Second // 过期时间
	statsTimeout  = 2 * time.Second               // 一轮统计任务的 Redis 操作使用 2 秒的超时预算
)

// 执行每一轮统计任务
func (s *DanmakuService) flushStats(ctx context.Context) {
	s.likesMu.Lock()
	stopping := s.stopping
	s.likesMu.Unlock()

	// 停机时按 0 人上报，清除本实例的心跳，同时提交剩余点赞。
	rooms := s.RoomManager()
	var online map[string]int
	if !stopping {
		online = rooms.OnlineSnapshot()
	}
	for roomID := range online {
		if _, ok := s.batches[roomID]; !ok {
			s.batches[roomID] = likeBatch{}
		}
	}
	// 将待提交点赞转换为批次
	batchID := rand.Text()
	s.likesMu.Lock()
	for roomID, n := range s.pendingLikes {
		if s.batches[roomID].count == 0 {
			s.batches[roomID] = likeBatch{
				id:    batchID,
				count: n,
			}

			delete(s.pendingLikes, roomID)
		}
	}
	s.likesMu.Unlock()

	ctx, cancel := context.WithTimeout(ctx, statsTimeout)
	defer cancel()
	// 上报本地数据并获取全局统计
	for roomID, batch := range s.batches {
		if ctx.Err() != nil {
			return
		}
		// 上一轮有成员、本轮快照中消失的房间需要向 Redis 上报 0。
		count := online[roomID]
		log := zap.L().Named("service.stats").With(zap.String("room_id", roomID), zap.Int("local_online", count), zap.String("batch_id", batch.id))

		stats, err := s.bus.ReportRoom(
			ctx,
			roomID,
			count,
			heartbeatTTL,
			batch.id,
			batch.count,
		)
		if err != nil {
			log.Error("上报统计失败", zap.String("event", "stats.report_failed"), zap.Error(err))
			continue
		}
		log.Debug("房间统计", zap.String("event", "stats.reported"), zap.Int64("online", stats.Online), zap.Int64("likes", stats.Likes))

		// 处理空闲房间的人数
		if count == 0 {
			delete(s.batches, roomID)

			log.Debug("已清除本实例的房间心跳", zap.String("event", "stats.cleared"))

			continue
		}
		// 广播统计结果
		s.batches[roomID] = likeBatch{}
		body, err := json.Marshal(stats)
		if err != nil {
			log.Error("统计正文编码失败", zap.String("event", "stats.encode_failed"), zap.Error(err))
			continue
		}
		msg, err := encodePacket(roomID, model.TypeStats, body)
		if err != nil {
			log.Error("统计包编码失败", zap.String("event", "stats.encode_failed"), zap.Error(err))
			continue
		}

		rooms.Broadcast(roomID, msg, true)
	}
}

// flushFinalStats 只在统计协程退出前调用。停止接收新点赞后，两个集合都由本协程独占。
func (s *DanmakuService) flushFinalStats() {
	s.likesMu.Lock()
	s.stopping = true
	s.likesMu.Unlock()

	ctx, cancel := context.WithTimeout(context.Background(), statsTimeout)
	defer cancel()

	const maxAttempts = 5
	for attempt := 0; attempt < maxAttempts && ctx.Err() == nil; attempt++ {
		s.flushStats(ctx)
		if len(s.batches) == 0 {
			if len(s.pendingLikes) == 0 {
				return
			}
			// 旧批次已经成功，立即提交同一房间随后收到的点赞。
			continue
		}
		// 失败的批次保留原编号，避免 Redis 已执行但响应丢失时重复计数。
		if attempt+1 < maxAttempts {
			select {
			case <-ctx.Done():
			case <-time.After(100 * time.Millisecond << attempt):
			}
		}
	}
	zap.L().Named("service.stats").Error("停机时仍有未确认的房间统计",
		zap.String("event", "stats.shutdown_incomplete"),
		zap.Int("pending_rooms", len(s.pendingLikes)), zap.Int("remaining_batches", len(s.batches)))
}

// startStats 仅由构造函数调用一次。
func (s *DanmakuService) startStats(parent context.Context) {
	ctx, cancel := context.WithCancel(parent)
	done := make(chan struct{})
	go func() {
		defer close(done)

		ticker := time.NewTicker(statsInterval)
		defer ticker.Stop()

		zap.L().Named("service.stats").Info("统计任务启动", zap.String("event", "stats.started"), zap.Duration("interval", statsInterval), zap.Duration("heartbeat_ttl", heartbeatTTL))

		for {
			select {
			case <-ticker.C:
				s.flushStats(ctx)
			case <-ctx.Done():
				s.flushFinalStats()
				return
			}
		}
	}()

	s.stopStats = func() {
		cancel()
		<-done
	}
}

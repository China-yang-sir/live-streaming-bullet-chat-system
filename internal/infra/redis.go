package infra

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"sync"
	"time"

	"example.com/live-stream-danmaku/internal/logger"
	"example.com/live-stream-danmaku/internal/model"
	"example.com/live-stream-danmaku/internal/ws"
	"github.com/gorilla/websocket"
	"github.com/redis/go-redis/v9"
	"go.uber.org/zap"
)

const (
	RoomChannelPrefix = "room:"
	RoomChannelSuffix = ":pubsub"
)

type RedisRoomBus struct {
	client      *redis.Client
	roomManager *ws.Manager
	serverID    string // 统一管理 Redis 实例标识
	sub         *redis.PubSub
	receiver    sync.WaitGroup // 等待消息接收协程退出
	closeOnce   sync.Once      // 防止重复关闭资源
}

// NewRedisRoomBus 在 Redis 确认房间频道订阅后返回，使用完毕后调用 Close。
func NewRedisRoomBus(ctx context.Context, addr, serverID string) (*RedisRoomBus, error) {
	options := &redis.Options{
		Addr:                  addr,
		ContextTimeoutEnabled: true, // 让 Redis 客户端在网络操作中使用上下文的超时设置
	}

	bus := &RedisRoomBus{
		client:      redis.NewClient(options),
		roomManager: ws.NewManager(),
		serverID:    serverID,
	}

	pattern := RoomChannelPrefix + "*" + RoomChannelSuffix
	bus.sub = bus.client.PSubscribe(ctx, pattern)
	if _, err := bus.sub.Receive(ctx); err != nil {
		return nil, errors.Join(fmt.Errorf("订阅 %s: %w", pattern, err), bus.Close())
	}

	messages := bus.sub.Channel()
	bus.receiver.Go(func() {
		for msg := range messages {
			// 从频道名提取房间号
			roomID := strings.TrimPrefix(msg.Channel, RoomChannelPrefix)
			roomID = strings.TrimSuffix(roomID, RoomChannelSuffix)

			var packet ws.Frame
			if err := json.Unmarshal([]byte(msg.Payload), &packet); err != nil {
				zap.L().Named("infra.redis").Error("解码失败", zap.String("event", "redis.decode_failed"), zap.String("room_id", roomID), zap.Error(err))
				continue
			}

			if packet.MessageType != websocket.TextMessage && packet.MessageType != websocket.BinaryMessage {
				logger.ForEvent("infra.redis", roomID, packet.EventID).Warn("不支持的消息类型", zap.String("event", "redis.invalid_frame"), zap.Int("frame_type", packet.MessageType))
				continue
			}
			if logger.DebugEnabled() {
				logger.ForEvent("infra.redis", roomID, packet.EventID).Debug("收到房间广播", zap.String("event", "redis.received"))
			}
			bus.roomManager.Broadcast(roomID, packet, false)
		}
	})

	return bus, nil
}

// RoomManager 返回订阅广播和房间统计共用的本机房间管理器。
func (bus *RedisRoomBus) RoomManager() *ws.Manager { return bus.roomManager }

// Close 停止订阅并等待已收到的消息提交完毕，再排空广播任务并关闭 Redis。
func (bus *RedisRoomBus) Close() error {
	var err error
	bus.closeOnce.Do(func() {
		subErr := bus.sub.Close()
		bus.receiver.Wait()
		bus.roomManager.Close()
		err = errors.Join(subErr, bus.client.Close())
	})
	return err
}

// 向 Redis 服务器发消息
func (bus *RedisRoomBus) Publish(
	ctx context.Context,
	roomID string,
	message ws.Frame,
) error {
	// 根据 roomID 生成 Redis 频道
	channel := RoomChannelPrefix + roomID + RoomChannelSuffix

	payload, err := json.Marshal(message)
	if err != nil {
		return fmt.Errorf("编码房间消息: %w", err)
	}
	if err := bus.client.Publish(ctx, channel, payload).Err(); err != nil {
		return fmt.Errorf("发布到 %s: %w", channel, err)
	}
	return nil
}

var reportRoomScript = redis.NewScript(`
local servers, likes, last = KEYS[1], KEYS[2], KEYS[3]
local prefix, id, online, ttl, batch, delta = unpack(ARGV)

if online == '0' then
    redis.call('DEL', prefix .. id)
    redis.call('SREM', servers, id)
else
    redis.call('SET', prefix .. id, online, 'PX', ttl)
    redis.call('SADD', servers, id)
    redis.call('PEXPIRE', servers, ttl * 2)
end

local total = 0

for _, server in ipairs(redis.call('SMEMBERS', servers)) do
    local n = redis.call('GET', prefix .. server)

    if n then
        total = total + tonumber(n)
    else
        redis.call('SREM', servers, server)
    end
end

if delta ~= '0' and redis.call('GET', last) ~= batch then
    redis.call('INCRBY', likes, delta)
    redis.call('SET', last, batch, 'EX', 86400)
end

return {total, redis.call('GET', likes) or '0'}
`)

// 在 Go 中调用 Redis 脚本
func (bus *RedisRoomBus) ReportRoom(
	ctx context.Context,
	roomID string,
	online int,
	ttl time.Duration,
	batchID string,
	likes int64,
) (model.StatsData, error) {
	prefix := RoomChannelPrefix + roomID + ":"
	keys := []string{
		prefix + "servers",
		prefix + "likes",
		prefix + "last_like" + bus.serverID,
	}

	values, err := reportRoomScript.Run(
		ctx,
		bus.client,
		keys,
		prefix+"online",
		bus.serverID,
		online,
		ttl.Milliseconds(),
		batchID,
		likes,
	).Int64Slice()

	if err != nil {
		return model.StatsData{}, err
	}

	if len(values) != 2 {
		return model.StatsData{}, fmt.Errorf("统计结果异常: %v", values)
	}

	return model.StatsData{
		Online: values[0],
		Likes:  values[1],
	}, nil
}

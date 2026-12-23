package ws

import (
	"context"
	"encoding/json"
	"fmt"
	"strings"

	"example.com/live-stream-danmaku/internal/logger"
	"example.com/live-stream-danmaku/internal/model"
	"go.uber.org/zap"
)

// Router 将客户端消息交给对应的业务回调。
type Router struct {
	send    func(context.Context, model.DanmakuMessage) error
	addLike func(string, int32) error
}

func NewRouter(
	send func(context.Context, model.DanmakuMessage) error,
	addLike func(string, int32) error,
) *Router {
	return &Router{send: send, addLike: addLike}
}

// Dispatch 按消息类型分发正文，房间和用户信息取自当前连接。
func (r *Router) Dispatch(ctx context.Context, client *Client, raw []byte) error {
	if client == nil {
		return fmt.Errorf("缺少 WebSocket 客户端")
	}
	var packet model.WsPacket
	if err := json.Unmarshal(raw, &packet); err != nil {
		return fmt.Errorf("消息不是有效的 JSON 包: %w", err)
	}

	switch packet.Type {
	case model.TypeDanmaku:
		var input struct {
			Content string `json:"content"`
		}
		if err := json.Unmarshal(packet.Data, &input); err != nil {
			return fmt.Errorf("解析弹幕正文: %w", err)
		}
		if strings.TrimSpace(input.Content) == "" {
			return fmt.Errorf("弹幕正文为空")
		}
		msg := model.NewDanmaku(client.roomID, client.userID, input.Content)
		if logger.DebugEnabled() {
			logger.ForEvent("ws.router", client.roomID, msg.EventID).Debug("读到弹幕",
				zap.String("event", "ws.received"), zap.Uint64("user_id", client.userID))
		}
		return r.send(ctx, msg)

	case model.TypeStats:
		return fmt.Errorf("102 是服务端统计, 客户端不能提交")

	case model.ActionLike:
		like := model.Like{Count: 1}
		if len(packet.Data) > 0 {
			if err := json.Unmarshal(packet.Data, &like); err != nil {
				return fmt.Errorf("解析点赞消息: %w", err)
			}
		}
		if err := r.addLike(client.roomID, like.Count); err != nil {
			return err
		}
		if logger.DebugEnabled() {
			zap.L().Named("ws.router").Debug("点赞已累加", zap.String("event", "like.accepted"),
				zap.String("room_id", client.roomID), zap.Uint64("user_id", client.userID), zap.Int32("count", like.Count))
		}
		return nil

	default:
		return fmt.Errorf("未知消息类型 %d", packet.Type)
	}
}

package ws

import (
	"context"
	"sync"
	"time"

	"github.com/gorilla/websocket"
	"go.uber.org/zap"
)

// 保存已编码的内容和事件元数据, JSON 标签兼容已有的 Redis 广播消息
type Frame struct {
	EventID     string `json:"event_id,omitempty"`
	MessageType int    `json:"message_type"`
	Content     []byte `json:"content"`
}

// 管理单条 WebSocket 连接
type Client struct {
	roomID string
	userID uint64
	conn   *websocket.Conn
	sendMu sync.Mutex // 退房时, 已提交的广播快照仍可能包含本连接, 发送和关闭必须互斥
	closed bool
	send   chan *Frame
}

// NewClient 创建连接对象，调用 Manager.Join 后才会接收房间广播。
func NewClient(conn *websocket.Conn, roomID string, userID uint64) *Client {
	return &Client{
		roomID: roomID,
		userID: userID,
		conn:   conn,
		send:   make(chan *Frame, 256),
	}
}

// 安全地向客户端发送队列投递消息
func (client *Client) safeSend(frame *Frame) bool {
	client.sendMu.Lock()
	defer client.sendMu.Unlock()
	if client.closed {
		return false
	}
	select {
	case client.send <- frame:
		return true
	default:
		return false
	}
}

func (client *Client) closeSend() {
	client.sendMu.Lock()
	defer client.sendMu.Unlock()
	if !client.closed {
		client.closed = true
		close(client.send)
	}
}

func (client *Client) ReadLoop(ctx context.Context, router *Router) {
	log := zap.L().Named("ws.read").With(zap.String("room_id", client.roomID), zap.Uint64("user_id", client.userID))
	defer log.Debug("读协程退出", zap.String("event", "ws.read_stopped"))
	for {
		frameType, content, err := client.conn.ReadMessage()
		if err != nil {
			if !websocket.IsCloseError(err, websocket.CloseNormalClosure, websocket.CloseGoingAway) {
				log.Error("读取失败", zap.String("event", "ws.read_failed"), zap.Error(err))
			}
			return
		}

		if frameType != websocket.TextMessage {
			log.Warn("忽略非文本帧", zap.String("event", "ws.frame_ignored"), zap.Int("frame_type", frameType))
			continue
		}

		err = router.Dispatch(ctx, client, content)
		if err != nil {
			log.Warn("消息处理失败", zap.String("event", "ws.dispatch_failed"), zap.Error(err))
		}
	}
}

func (client *Client) WriteLoop() {
	log := zap.L().Named("ws.write").With(zap.String("room_id", client.roomID), zap.Uint64("recipient_id", client.userID))
	defer log.Debug("写协程退出", zap.String("event", "ws.write_stopped"))
	for message := range client.send {
		if err := client.conn.SetWriteDeadline(time.Now().Add(5 * time.Second)); err != nil {
			log.Error("写入期限设置失败", zap.String("event", "ws.deadline_failed"), zap.String("event_id", message.EventID), zap.Error(err))
			return
		}

		if err := client.conn.WriteMessage(message.MessageType, message.Content); err != nil {
			log.Error("写回失败", zap.String("event", "ws.write_failed"), zap.String("event_id", message.EventID), zap.Error(err))
			return
		}
		if message.EventID == "" {
			continue
		}
		if ce := log.Check(zap.DebugLevel, "已写入连接"); ce != nil {
			ce.Write(zap.String("event", "ws.written"), zap.String("event_id", message.EventID))
		}
	}
}

package api

import (
	"context"
	"crypto/rand"
	"encoding/json"
	"net/http"
	"strconv"
	"strings"

	"example.com/live-stream-danmaku/internal/logger"
	"example.com/live-stream-danmaku/internal/model"
	"example.com/live-stream-danmaku/internal/service"
	"example.com/live-stream-danmaku/internal/ws"
	"github.com/gin-gonic/gin"
	"github.com/gorilla/websocket"
	"go.uber.org/zap"
)

var upgrader = websocket.Upgrader{}

type ChatHandler struct {
	service *service.DanmakuService
	router  *ws.Router
}

func NewChatHandler(svc *service.DanmakuService) *ChatHandler {
	router := ws.NewRouter(func(ctx context.Context, msg model.DanmakuMessage) error {
		_, err := svc.HandleDanmaku(ctx, msg)
		return err
	}, svc.AddLike)

	return &ChatHandler{service: svc, router: router}
}

func (h *ChatHandler) Danmaku(c *gin.Context) {
	w, r := c.Writer, c.Request
	// 解析 HTTP 请求体
	var packet model.WsPacket
	if err := json.NewDecoder(r.Body).Decode(&packet); err != nil {
		http.Error(w, "invalid packet JSON", http.StatusBadRequest)
		return
	}
	// 判断消息类型
	if packet.Type != model.TypeDanmaku {
		http.Error(w, "unsupported message type", http.StatusBadRequest)
		return
	}

	// 只读取客户端能提交的字段，事件编号和发送时间由服务端生成。
	var msg struct {
		RoomID  string `json:"room_id"`
		UserID  uint64 `json:"user_id"`
		Content string `json:"content"`
	}
	if err := json.Unmarshal(packet.Data, &msg); err != nil {
		http.Error(w, "invalid danmaku data", http.StatusBadRequest)
		return
	}

	// 检验弹幕数据是否合法
	if strings.TrimSpace(msg.RoomID) == "" || strings.TrimSpace(msg.Content) == "" || msg.UserID == 0 {
		http.Error(w, "room_id, user_id and content are required", http.StatusBadRequest)
		return
	}

	// 构建输入消息
	input := model.NewDanmaku(msg.RoomID, msg.UserID, msg.Content)
	if logger.DebugEnabled() {
		logger.ForEvent("api", input.RoomID, input.EventID).Debug("读到 HTTP 弹幕", zap.String("event", "http.received"), zap.Uint64("user_id", input.UserID))
	}

	// 调用业务层处理消息
	result, err := h.service.HandleDanmaku(r.Context(), input)
	// 返回两条投递路径各自的处理结果
	status := http.StatusAccepted
	if err != nil {
		status = http.StatusServiceUnavailable
	}
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	if err := json.NewEncoder(w).Encode(result); err != nil {
		logger.ForEvent("api", input.RoomID, input.EventID).Error("回复 HTTP 请求失败", zap.String("event", "http.response_failed"), zap.Error(err))
	}
}

// 处理 WebSocket 请求
func (h *ChatHandler) ConnectWebSocket(c *gin.Context) {
	roomID := c.DefaultQuery("room_id", "1001")
	if strings.TrimSpace(roomID) == "" {
		c.String(http.StatusBadRequest, "room_id cannot be empty")
		return
	}

	userID, err := strconv.ParseUint(c.DefaultQuery("user_id", "1"), 10, 64)
	if err != nil || userID == 0 {
		c.String(http.StatusBadRequest, "user_id must be a positive integer")
		return
	}

	log := zap.L().Named("api.ws").With(zap.String("room_id", roomID), zap.Uint64("user_id", userID))
	// 升级为 WebSocket
	conn, err := upgrader.Upgrade(c.Writer, c.Request, nil)
	if err != nil {
		log.Warn("握手失败", zap.String("event", "ws.upgrade_failed"), zap.Error(err))
		return
	}

	rooms := h.service.RoomManager()
	client := ws.NewClient(conn, roomID, userID)
	log = log.With(zap.String("connection_id", rand.Text()))
	rooms.Join(client)
	log.Debug("加入房间", zap.String("event", "ws.joined"))

	writeDone := make(chan struct{})
	defer func() {
		rooms.Leave(client)
		<-writeDone
		log.Debug("连接清理完成", zap.String("event", "ws.closed"))
	}()
	go func() {
		defer close(writeDone)
		defer conn.Close()
		client.WriteLoop()
	}()
	client.ReadLoop(c.Request.Context(), h.router)
}

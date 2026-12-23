package model

import (
	"crypto/rand"
	"encoding/json"
	"strings"
	"time"
	"unicode/utf8"
)

const (
	TypeDanmaku = 101
	TypeStats   = 102
	ActionLike  = 103
)

// 定义统一的消息信封
type WsPacket struct {
	RoomID string          `json:"room_id,omitempty"`
	Type   int             `json:"type"`
	Data   json.RawMessage `json:"data"`
}

// DanmakuMessage 的 ID 只由 MySQL 分配
// EventID 在传输、日志和入库去重时保持一致
type DanmakuMessage struct {
	ID       uint64    `gorm:"primaryKey;autoIncrement" json:"-"`
	EventID  string    `gorm:"type:varchar(128) CHARACTER SET utf8mb4 COLLATE utf8mb4_0900_bin;uniqueIndex:ux_danmaku_event_id" json:"event_id,omitempty"`
	RoomID   string    `gorm:"type:text;not null" json:"room_id"`
	UserID   uint64    `gorm:"not null" json:"user_id"`
	Content  string    `gorm:"type:longtext;not null" json:"content"`
	SendTime time.Time `gorm:"type:datetime(6);not null" json:"send_time"`
}

// TableName 沿用原有弹幕表, 避免 GORM 按结构体名称另建表
func (DanmakuMessage) TableName() string { return "danmaku_records" }

// ValidEventID 与 event_id 列约束一致，避免不可入库的编号阻塞整个批次。
func ValidEventID(id string) bool {
	return strings.TrimSpace(id) != "" && utf8.ValidString(id) && utf8.RuneCountInString(id) <= 128
}

// QuarantinedMessage 按原始 Kafka 位点去重。非法 JSON 和空消息也需原样保存。
type QuarantinedMessage struct {
	Topic       string    `gorm:"type:varchar(249) CHARACTER SET ascii COLLATE ascii_bin;primaryKey"`
	PartitionID int32     `gorm:"primaryKey;autoIncrement:false"`
	KafkaOffset int64     `gorm:"primaryKey;autoIncrement:false"`
	RecordKey   []byte    `gorm:"type:longblob"`
	Payload     []byte    `gorm:"type:longblob"`
	Reason      string    `gorm:"type:varchar(64);not null"`
	CreatedAt   time.Time `gorm:"type:datetime(6);not null"`
}

func (QuarantinedMessage) TableName() string { return "danmaku_quarantine" }

// StatsData 房间统计信息
type StatsData struct {
	Online int64 `json:"online"`
	Likes  int64 `json:"likes"`
}

// Like 用户点赞信息
type Like struct {
	Count int32 `json:"count"`
}

// 创建弹幕
func NewDanmaku(
	roomID string,
	userID uint64,
	content string,
) DanmakuMessage {
	return DanmakuMessage{
		EventID:  rand.Text(),
		RoomID:   roomID,
		UserID:   userID,
		Content:  content,
		SendTime: time.Now().UTC().Truncate(time.Microsecond),
	}
}

package infra

import (
	"bytes"
	"context"
	"database/sql/driver"
	"errors"
	"io"
	"net"
	"time"

	"example.com/live-stream-danmaku/internal/model"
	"github.com/go-sql-driver/mysql"
	"gorm.io/gorm"
)

// IsTransientDBError 只对连接中断、临时资源不足、超时和死锁进行快速重试。
func IsTransientDBError(err error) bool {
	var dbErr *mysql.MySQLError
	if errors.As(err, &dbErr) {
		switch dbErr.Number {
		case 1040, 1042, 1053, 1158, 1159, 1160, 1161, 1203, 1205, 1213, 2002, 2003, 2006, 2013:
			return true
		}
	}
	var networkErr net.Error
	return errors.As(err, &networkErr) || errors.Is(err, context.DeadlineExceeded) ||
		errors.Is(err, driver.ErrBadConn) || errors.Is(err, mysql.ErrInvalidConn) ||
		errors.Is(err, io.EOF) || errors.Is(err, io.ErrUnexpectedEOF)
}

// GORM 回滚时可能再次报错，导致错误链只保留事务错误。保留写入超时用于分类。
func writeError(ctx context.Context, err error) error {
	if err != nil && ctx.Err() != nil {
		return ctx.Err()
	}
	return err
}

// Quarantine 仅在持久化成功或确认该位点已保存相同原文后返回成功。
func Quarantine(ctx context.Context, db *gorm.DB, record model.QuarantinedMessage) error {
	ctx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	db = db.WithContext(ctx)
	err := writeError(ctx, db.Create(&record).Error)
	var dbErr *mysql.MySQLError
	if !errors.As(err, &dbErr) || dbErr.Number != 1062 {
		return err
	}
	var existing model.QuarantinedMessage
	if err := db.Select("record_key", "payload").
		Where("topic = ? AND partition_id = ? AND kafka_offset = ?", record.Topic, record.PartitionID, record.KafkaOffset).
		Take(&existing).Error; err != nil {
		return writeError(ctx, err)
	}
	if !bytes.Equal(existing.RecordKey, record.RecordKey) || !bytes.Equal(existing.Payload, record.Payload) {
		return errors.New("同一 Kafka 位点已隔离其他内容")
	}
	return nil
}

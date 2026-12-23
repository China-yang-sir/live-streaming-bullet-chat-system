package infra

import (
	"context"
	"database/sql"
	"fmt"
	"slices"
	"time"

	"example.com/live-stream-danmaku/internal/model"
	driver "github.com/go-sql-driver/mysql"
	"go.uber.org/zap"
	"gorm.io/driver/mysql"
	"gorm.io/gorm"
	"gorm.io/gorm/clause"
	gormlogger "gorm.io/gorm/logger"
)

// OpenDB 打开数据库并初始化弹幕表和隔离表, 失败时释放连接池并返回错误
func OpenDB(dsn string) (*gorm.DB, error) {
	cfg, err := driver.ParseDSN(dsn)
	if err != nil {
		return nil, err
	}
	if cfg.Timeout == 0 {
		cfg.Timeout = 5 * time.Second
	}
	cfg.ClientFoundRows = false
	pool, err := sql.Open("mysql", cfg.FormatDSN())
	if err != nil {
		return nil, err
	}
	db, err := gorm.Open(mysql.New(mysql.Config{Conn: pool}), &gorm.Config{
		Logger: gormlogger.Default.LogMode(gormlogger.Silent), // 防止 SQL 日志输出弹幕正文和连接信息
	})
	if err != nil {
		pool.Close()
		return nil, err
	}

	pool.SetMaxOpenConns(10)
	pool.SetMaxIdleConns(5)
	pool.SetConnMaxLifetime(5 * time.Minute)

	if err := db.AutoMigrate(&model.DanmakuMessage{}, &model.QuarantinedMessage{}); err != nil {
		zap.L().Named("infra").Error("弹幕表迁移失败", zap.String("event", "mysql.migration_failed"),
			zap.String("error_type", fmt.Sprintf("%T", err)))
		pool.Close()
		return nil, err
	}
	if err := checkEventIndex(db); err != nil {
		zap.L().Named("infra").Error("请检查弹幕表的 event_id 列和唯一索引", zap.String("event", "mysql.index_check_failed"),
			zap.String("error_type", fmt.Sprintf("%T", err)))
		pool.Close()
		return nil, err
	}
	zap.L().Named("infra").Info("MySQL 已就绪", zap.String("event", "mysql.ready"))
	return db, nil
}

// MySQL 的 ON DUPLICATE KEY 对任意唯一键生效。避免索引同名但非唯一、
// 只索引前缀或存在其他业务唯一键时，将不同事件静默当作重放。
func checkEventIndex(db *gorm.DB) error {
	var keys []struct {
		Name          string
		CollationName string
		SubPart       *int
		MaxLen        int
	}
	err := db.Raw(`
		SELECT s.COLUMN_NAME AS name, c.COLLATION_NAME AS collation_name,
		       s.SUB_PART AS sub_part, c.CHARACTER_MAXIMUM_LENGTH AS max_len
		FROM information_schema.STATISTICS s
		LEFT JOIN information_schema.COLUMNS c USING (TABLE_SCHEMA, TABLE_NAME, COLUMN_NAME)
		WHERE s.TABLE_SCHEMA = DATABASE() AND s.TABLE_NAME = 'danmaku_records'
		  AND s.NON_UNIQUE = 0 AND s.INDEX_NAME <> 'PRIMARY'`).Scan(&keys).Error
	if err != nil {
		return err
	}
	if len(keys) != 1 || keys[0].Name != "event_id" || keys[0].SubPart != nil ||
		keys[0].CollationName != "utf8mb4_0900_bin" || keys[0].MaxLen != 128 {
		return fmt.Errorf("弹幕表须以完整的 event_id 作为唯一业务键")
	}
	return nil
}

// SaveBatch 返回实际新增行数。同一事件首次写入的内容保持不变。
// 每批最多 100 条，所有批次共用 5 秒的超时预算。
func SaveBatch(ctx context.Context, db *gorm.DB, rows []model.DanmakuMessage) (int64, error) {
	if len(rows) == 0 {
		return 0, nil
	}
	const batchSize = 100
	ctx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()

	for i := range rows {
		if !model.ValidEventID(rows[i].EventID) {
			return 0, fmt.Errorf("第 %d 条弹幕的 event_id 无效", i+1)
		}
	}
	// 不传入自增主键，也不把 GORM 对混合批次推算的主键写回调用方。
	batch := slices.Clone(rows)
	// MySQL 8.4 在同批重复时可能拒绝 GORM DoNothing 生成的 id=id（错误 1869）。
	// 改用 event_id=event_id，既不碰自增列，也不覆盖原来的弹幕。
	eventID := clause.Column{Name: "event_id"}
	result := db.WithContext(ctx).Omit("ID").
		Clauses(clause.OnConflict{DoUpdates: clause.Set{{Column: eventID, Value: eventID}}}).
		CreateInBatches(&batch, batchSize)
	if result.Error != nil {
		return 0, writeError(ctx, result.Error)
	}
	return result.RowsAffected, nil
}

// CloseDB 在消费者完成最后一批写入后释放数据库连接池。
func CloseDB(db *gorm.DB) error {
	pool, err := db.DB()
	if err != nil {
		return err
	}
	return pool.Close()
}

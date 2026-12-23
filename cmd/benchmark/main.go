package main

import (
	"context"
	"crypto/rand"
	"encoding/json"
	"flag"
	"fmt"
	"net/url"
	"os"
	"os/signal"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"time"

	"example.com/live-stream-danmaku/internal/logger"
	"example.com/live-stream-danmaku/internal/model"
	"github.com/gorilla/websocket"
	"go.uber.org/zap"
)

type config struct {
	url, room                          string
	clients, senders, qps, parallel    int
	duration, drain, interval, timeout time.Duration
}

func main() { os.Exit(logger.Run("benchmark", run)) }

func run() error {
	var c config
	flag.StringVar(&c.url, "url", "ws://127.0.0.1:8080/ws", "WebSocket 地址")
	flag.StringVar(&c.room, "room", "", "房间号，默认生成独立压测房间")
	flag.IntVar(&c.clients, "clients", 0, "目标连接数（必填）")
	flag.IntVar(&c.parallel, "parallel", 32, "同时建连的最大数量")
	flag.IntVar(&c.senders, "senders", 1, "从在线连接中选取的发送者数量")
	flag.IntVar(&c.qps, "qps", 10, "所有发送者合计目标上行 QPS，0 表示只保持连接")
	flag.DurationVar(&c.duration, "duration", 10*time.Second, "建连结束后的压测时长")
	flag.DurationVar(&c.interval, "interval", time.Second, "采样间隔")
	flag.DurationVar(&c.drain, "drain", 2*time.Second, "停发后继续接收的时长")
	flag.DurationVar(&c.timeout, "timeout", 5*time.Second, "单次建连或写入的超时")
	flag.Parse()
	if c.room == "" {
		c.room = fmt.Sprintf("day19-%d", time.Now().UnixNano())
	}
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	_, err := benchmark(ctx, c)
	return err
}

func (c config) validate() error {
	u, err := url.Parse(c.url)
	switch {
	case err != nil || (u.Scheme != "ws" && u.Scheme != "wss") || u.Hostname() == "" || u.Fragment != "":
		return fmt.Errorf("-url 请使用完整的 ws:// 或 wss:// 地址")
	case strings.TrimSpace(c.room) == "":
		return fmt.Errorf("-room 不能为空白")
	case c.clients <= 0 || c.parallel <= 0:
		return fmt.Errorf("-clients 和 -parallel 必须大于 0")
	case c.senders < 1 || c.senders > c.clients:
		return fmt.Errorf("-senders 必须处于 1 到 -clients 之间")
	case c.qps < 0 || c.qps > int(time.Second):
		return fmt.Errorf("-qps 必须处于 0 到 1000000000 之间")
	case c.duration <= 0 || c.interval <= 0 || c.timeout <= 0 || c.drain < 0:
		return fmt.Errorf("-duration、-interval、-timeout 必须为正，-drain 不能为负")
	}
	return nil
}

type loadTest struct {
	config
	log    *zap.Logger
	prefix string

	readers  sync.WaitGroup
	stopping atomic.Bool

	active, dialFailed, readErrors, writeErrors atomic.Int64
	issued, sent, received, duplicates, ignored atomic.Int64
}

type result struct {
	connected                             int
	active, sent, expected, received, gap int64
	duplicates, ignored                   int64
	upQPS, downQPS                        float64
	backlogAtStop, peakBacklog            int64
}

func (b *loadTest) snapshot(connected int) result {
	r := result{
		connected:  connected,
		active:     b.active.Load(),
		received:   b.received.Load(),
		sent:       b.sent.Load(),
		duplicates: b.duplicates.Load(),
		ignored:    b.ignored.Load(),
	}
	// 固定开测人数，中途断连仍计入应收。瞬时读写计数可能有先后差。
	r.expected = r.sent * int64(connected)
	r.gap = max(0, r.expected-r.received)
	return r
}

func (r *result) rates(prev result, elapsed time.Duration) {
	if elapsed > 0 {
		r.upQPS = float64(r.sent-prev.sent) / elapsed.Seconds()
		r.downQPS = float64(r.received-prev.received) / elapsed.Seconds()
	}
}

func (r result) fields() []zap.Field {
	return []zap.Field{
		zap.Int64("active", r.active),
		zap.Int64("sent", r.sent),
		zap.Int64("expected", r.expected),
		zap.Int64("received", r.received),
		zap.Float64("up_qps", r.upQPS),
		zap.Float64("down_qps", r.downQPS),
		zap.Int64("duplicates", r.duplicates),
		zap.Int64("ignored", r.ignored),
	}
}

func benchmark(ctx context.Context, c config) (result, error) {
	if err := c.validate(); err != nil {
		return result{}, err
	}
	b := &loadTest{
		config: c,
		prefix: "day19-" + rand.Text() + ":",
		log:    zap.L().With(zap.String("room_id", c.room), zap.Int("target_clients", c.clients)),
	}
	begin := time.Now()
	clients := b.connect(ctx)
	defer b.close(clients)
	connected := len(clients)
	senders := min(c.senders, connected)
	if c.qps == 0 {
		senders = 0
	}
	log := b.log.With(zap.Int("connected", connected), zap.Int("senders", senders), zap.Int("target_qps", c.qps))
	log.Info("建连结束", zap.String("event", "wsbench.ready"),
		zap.Int64("dial_failed", b.dialFailed.Load()), zap.Duration("connect_time", time.Since(begin)),
		zap.Duration("duration", c.duration), zap.Duration("drain", c.drain))
	if ctx.Err() != nil {
		return result{}, ctx.Err()
	}
	if connected == 0 {
		return result{}, fmt.Errorf("没有可用连接，请检查 -url 和服务端状态")
	}

	// 建连和排空都不计入发送阶段的平均 QPS。
	start := time.Now()
	sending, cancel := context.WithDeadline(ctx, start.Add(c.duration))
	defer cancel()
	var writers sync.WaitGroup
	for i := range senders {
		writers.Go(func() { b.send(sending, clients[i], start, i, senders) })
	}
	ticker := time.NewTicker(c.interval)
	defer ticker.Stop()
	prevTime, prev := start, result{}
	var peak int64
	for sending.Err() == nil {
		select {
		case <-sending.Done():
		case <-ticker.C:
			now := time.Now()
			r := b.snapshot(connected)
			r.rates(prev, now.Sub(prevTime))
			peak = max(peak, r.gap)
			log.Info("压测采样", append(r.fields(), zap.String("event", "wsbench.sample"),
				zap.Int64("backlog", r.gap))...)
			prevTime, prev = now, r
		}
	}
	writers.Wait()
	elapsed := time.Since(start)
	stop := b.snapshot(connected)
	stop.rates(result{}, elapsed)

	// 所有写协程都退出后保留读协程，给在途广播一个有限的接收窗口。
	if stop.sent > 0 && c.drain > 0 {
		select {
		case <-ctx.Done():
		case <-time.After(c.drain):
		}
	}
	final := b.snapshot(connected)
	final.upQPS, final.downQPS = stop.upQPS, stop.downQPS
	final.backlogAtStop = stop.gap
	final.peakBacklog = max(peak, stop.gap)
	var gapRatio float64
	if final.expected > 0 {
		gapRatio = float64(final.gap) / float64(final.expected)
	}
	log.Info("WebSocket 压测结束", append(final.fields(),
		zap.String("event", "wsbench.finished"), zap.Duration("elapsed", elapsed),
		zap.Int64("backlog_at_stop", final.backlogAtStop), zap.Int64("peak_backlog", final.peakBacklog),
		zap.Int64("gap", final.gap), zap.Float64("gap_ratio", gapRatio),
		zap.Int64("dial_failed", b.dialFailed.Load()), zap.Int64("read_errors", b.readErrors.Load()),
		zap.Int64("write_errors", b.writeErrors.Load()), zap.Bool("interrupted", ctx.Err() != nil))...)
	if err := ctx.Err(); err != nil {
		return final, err
	}
	if final.active == 0 {
		return final, fmt.Errorf("压测连接已全部断开")
	}
	if c.qps > 0 && final.sent == 0 {
		return final, fmt.Errorf("未成功写入任何弹幕，请检查发送连接和压测时长")
	}
	return final, nil
}

type client struct {
	conn *websocket.Conn
	done chan struct{}
}

// 对应 model.WsPacket 和 model.DanmakuMessage，只解析压测需要的字段。
// 上行的 room_id 由连接指定，下行用它校验房间。
type packet struct {
	Room string `json:"room_id,omitempty"`
	Type int    `json:"type"`
	Data struct {
		Content string `json:"content"`
	} `json:"data"`
}

// 并发限制只覆盖建连和确认入房，已经就绪的连接持续读取广播。
func (b *loadTest) connect(ctx context.Context) []*client {
	base, _ := url.Parse(b.url) // 在 validate 中已检查
	clients := make([]*client, b.clients)
	limit := make(chan struct{}, min(b.parallel, b.clients))
	var dials sync.WaitGroup
	for i := range clients {
		if ctx.Err() != nil {
			break
		}
		limit <- struct{}{}
		dials.Go(func() {
			defer func() { <-limit }()
			u := *base
			query := u.Query()
			query.Set("room_id", b.room)
			query.Set("user_id", strconv.Itoa(i+1))
			u.RawQuery = query.Encode()
			c, err := b.dial(ctx, u.String())
			if err != nil {
				if b.dialFailed.Add(1) == 1 {
					b.log.Error("首次建连失败", zap.Error(err))
				}
				return
			}
			clients[i] = c
		})
	}
	dials.Wait()
	return slices.DeleteFunc(clients, func(c *client) bool {
		return c == nil || c.closed()
	})
}

func (c *client) closed() bool {
	select {
	case <-c.done:
		return true
	default:
		return false
	}
}

func (b *loadTest) dial(ctx context.Context, address string) (*client, error) {
	ctx, cancel := context.WithTimeout(ctx, b.timeout)
	defer cancel()
	conn, _, err := websocket.DefaultDialer.DialContext(ctx, address, nil)
	if err != nil {
		return nil, err
	}

	// 服务端先 Upgrade 再 Join。收到 Pong 表示它已进入 Join 之后的 ReadLoop。
	deadline, _ := ctx.Deadline()
	if err := conn.WriteControl(websocket.PingMessage, []byte(b.prefix), deadline); err != nil {
		conn.Close()
		return nil, err
	}
	c := &client{conn: conn, done: make(chan struct{})}
	ready := make(chan struct{})
	joined := false
	conn.SetPongHandler(func(data string) error {
		if !joined && data == b.prefix {
			joined = true
			b.active.Add(1)
			close(ready)
		}
		return nil
	})
	b.readers.Go(func() {
		defer close(c.done)
		defer conn.Close()
		var seen sequenceSet
		for {
			kind, raw, err := conn.ReadMessage()
			if err != nil {
				if joined {
					b.active.Add(-1)
					if !b.stopping.Load() && b.readErrors.Add(1) == 1 {
						b.log.Error("首次接收中断", zap.Error(err))
					}
				}
				return
			}
			b.record(&seen, kind, raw)
		}
	})
	select {
	case <-ready:
		return c, nil
	case <-c.done:
		return nil, fmt.Errorf("确认入房前连接关闭")
	case <-ctx.Done():
		conn.Close()
		return nil, ctx.Err()
	}
}

// 每个读协程独占一个位图。同一序号在每条连接上仅计一次，允许广播乱序。
type sequenceSet []uint64

func (s *sequenceSet) add(seq int64) bool {
	word, bit := (seq-1)/64, uint64(1)<<((seq-1)%64)
	for int64(len(*s)) <= word {
		*s = append(*s, 0)
	}
	if (*s)[word]&bit != 0 {
		return false
	}
	(*s)[word] |= bit
	return true
}

func (b *loadTest) record(seen *sequenceSet, kind int, raw []byte) {
	var msg packet
	if kind != websocket.TextMessage || json.Unmarshal(raw, &msg) != nil ||
		msg.Type != model.TypeDanmaku || msg.Room != b.room {
		b.ignored.Add(1)
		return
	}
	suffix, ok := strings.CutPrefix(msg.Data.Content, b.prefix)
	seq, err := strconv.ParseInt(suffix, 10, 64)
	if !ok || err != nil || seq < 1 || seq > b.issued.Load() {
		b.ignored.Add(1)
		return
	}
	if !seen.add(seq) {
		b.duplicates.Add(1)
		return
	}
	b.received.Add(1)
}

// 各发送者在同一条时间线上错开发送。跟不上时跳过过期时隙，避免突发补发。
func (b *loadTest) send(ctx context.Context, c *client, start time.Time, index, senders int) {
	step := time.Second * time.Duration(senders) / time.Duration(b.qps)
	next := start.Add(time.Second * time.Duration(index) / time.Duration(b.qps))
	end, _ := ctx.Deadline()
	timer := time.NewTimer(time.Until(next))
	defer timer.Stop()
	msg := packet{Type: model.TypeDanmaku}
	for next.Before(end) {
		select {
		case <-ctx.Done():
			return
		case <-c.done:
			return
		case <-timer.C:
		}
		now := time.Now()
		if !now.Before(end) || ctx.Err() != nil {
			return
		}
		msg.Data.Content = b.prefix + strconv.FormatInt(b.issued.Add(1), 10)
		deadline := now.Add(b.timeout)
		if end.Before(deadline) {
			deadline = end
		}
		err := c.conn.SetWriteDeadline(deadline)
		if err == nil {
			err = c.conn.WriteJSON(&msg)
		}
		if err != nil {
			if b.writeErrors.Add(1) == 1 {
				b.log.Error("首次发送失败", zap.Error(err))
			}
			c.conn.Close()
			return
		}
		b.sent.Add(1)
		next = next.Add(step * (1 + time.Since(next)/step))
		timer.Reset(time.Until(next))
	}
}

func (b *loadTest) close(clients []*client) {
	b.stopping.Store(true)
	frame := websocket.FormatCloseMessage(websocket.CloseNormalClosure, "")
	deadline := time.Now().Add(time.Second)
	for _, c := range clients {
		c.conn.WriteControl(websocket.CloseMessage, frame, deadline)
		c.conn.Close()
	}
	b.readers.Wait()
}

package ws

import (
	"hash/maphash"
	"sync"

	"example.com/live-stream-danmaku/internal/logger"
	"go.uber.org/zap"
)

const (
	workerCount          = 100  // 广播 Worker 数量
	broadcastJobChanSize = 1000 // 所有分片共享的待处理广播任务上限
	initClientPoolCap    = 500
)

// 一个局部的分片房间管理器
type roomShard struct {
	mu     sync.RWMutex
	rooms  map[string]map[*Client]struct{}
	jobs   chan *broadcastJob // 保存当前分片中等待 Worker 处理的广播任务
	closed bool               // 记录当前分片是否关闭
}

// 将一次广播封装成一个独立任务, 交给 Worker 执行
type broadcastJob struct {
	clients []*Client // 本次需要广播的客户端
	frame   *Frame    // 本次广播的消息内容
	result  chan int  // 广播时未成功入队的连接数量
}

type Manager struct {
	seed      maphash.Seed
	shards    []roomShard    // 保存所有的房间分片
	slots     chan struct{}  // 所有分片共享的待处理广播任务数量上限
	jobPool   sync.Pool      // 复用广播任务对象及其内部的用户切片
	workers   sync.WaitGroup // 确保服务关闭时能够等待所有广播 Worker 执行完毕
	closeOnce sync.Once      // 保证整个 Manager 的关闭逻辑只执行一次
}

// 利用哈希算法将房间分配到不同的分片
func (m *Manager) shard(roomID string) *roomShard {
	hash := maphash.String(m.seed, roomID)
	index := hash % uint64(len(m.shards))
	return &m.shards[index]
}

// 启动广播 Worker
// 使用完毕后, 调用 Close 排空任务并停止 Worker
func NewManager() *Manager {
	m := &Manager{
		seed:   maphash.MakeSeed(),
		shards: make([]roomShard, workerCount),
		slots:  make(chan struct{}, broadcastJobChanSize),
	}
	m.jobPool.New = func() any {
		return &broadcastJob{clients: make([]*Client, 0, initClientPoolCap)}
	}
	for i := range m.shards {
		s := &m.shards[i]
		s.rooms = make(map[string]map[*Client]struct{})
		s.jobs = make(chan *broadcastJob, broadcastJobChanSize)
		m.workers.Go(func() { m.broadcastWorker(s.jobs) })
	}
	return m
}

// 服务端退出时, 关闭房间管理器，释放相关资源
func (m *Manager) Close() {
	m.closeOnce.Do(func() {
		for i := range m.shards {
			s := &m.shards[i]
			s.mu.Lock()
			s.closed = true
			close(s.jobs)
			s.mu.Unlock()
		}
		m.workers.Wait()
		for i := range m.shards {
			s := &m.shards[i]
			s.mu.Lock()
			for _, members := range s.rooms {
				for client := range members {
					client.closeSend()
				}
			}
			clear(s.rooms)
			s.mu.Unlock()
		}
	})
}

func (m *Manager) Join(client *Client) {
	roomID := client.roomID
	s := m.shard(roomID)
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed {
		client.closeSend()
		return
	}
	members := s.rooms[roomID]
	if members == nil {
		members = make(map[*Client]struct{})
		s.rooms[roomID] = members
	}
	members[client] = struct{}{}
}

func (m *Manager) Leave(client *Client) {
	roomID := client.roomID
	s := m.shard(roomID)
	s.mu.Lock()
	members := s.rooms[roomID]
	if _, ok := members[client]; !ok {
		s.mu.Unlock()
		return
	}
	delete(members, client)
	empty := len(members) == 0
	if empty {
		delete(s.rooms, roomID)
	}
	s.mu.Unlock()
	client.closeSend()

	if logger.DebugEnabled() {
		log := zap.L().Named("ws.manager").With(zap.String("room_id", roomID))
		log.Debug("退出房间", zap.String("event", "room.left"))
		if empty {
			log.Debug("本地空房间已清理", zap.String("event", "room.deleted"))
		}
	}
}

// Broadcast 提交房间广播。提交后须保持 message.Content 只读。
// wait 为 true 时等待 Worker 完成投递，返回未能进入发送队列的连接数。
// wait 为 false 时只返回提交阶段跳过的连接数。两种模式都不等待网络写入。
func (m *Manager) Broadcast(roomID string, message Frame, wait bool) int {
	s := m.shard(roomID)
	s.mu.RLock()
	members := s.rooms[roomID]
	total := len(members)
	if s.closed || total == 0 {
		s.mu.RUnlock()
		return total
	}

	select {
	case m.slots <- struct{}{}:
	default:
		s.mu.RUnlock()
		return total
	}
	job := m.jobPool.Get().(*broadcastJob)
	job.frame = &message
	// 判断客户端切片的容量是否足够
	if cap(job.clients) < total {
		job.clients = make([]*Client, 0, total)
	}
	for client := range members {
		job.clients = append(job.clients, client)
	}
	var result chan int
	if wait {
		result = make(chan int, 1)
	}
	job.result = result
	s.jobs <- job
	s.mu.RUnlock()

	if wait {
		return <-result
	}
	return 0
}

// 持续消费广播任务并进行投递
func (m *Manager) broadcastWorker(jobs <-chan *broadcastJob) {
	for job := range jobs {
		<-m.slots
		skipped := 0
		for _, client := range job.clients {
			sent := client.safeSend(job.frame)
			if job.result != nil && !sent {
				skipped++
			}
		}
		if job.result != nil {
			job.result <- skipped
		}

		// 清除连接引用，避免池中的旧快照延长已断开连接的生命周期。
		clear(job.clients)
		*job = broadcastJob{clients: job.clients[:0]}
		m.jobPool.Put(job)
	}
}

// OnlineSnapshot 分片读取，每个房间的连接数在对应分片的读锁内取得。
func (m *Manager) OnlineSnapshot() map[string]int {
	counts := make(map[string]int)
	for i := range m.shards {
		s := &m.shards[i]
		s.mu.RLock()
		for roomID, members := range s.rooms {
			counts[roomID] = len(members)
		}
		s.mu.RUnlock()
	}
	return counts
}

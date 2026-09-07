package persistence

import (
	"bytes"
	"encoding/binary"
	"fmt"
	"math"
	"sync"
	"sync/atomic"
	"time"

	"orderbook-wal-lab/common"

	"github.com/linxGnu/grocksdb"
)

const (
	// MaxBatchSize committer 单次刷盘最多合并的记录数
	MaxBatchSize = 1000
	// MaxFlushDelay 攒批等待上限：批次首条任务到达后，最多再等多久就刷盘
	MaxFlushDelay = time.Millisecond
	// defaultChanBuffer channel 缓冲区大小（支持高并发）
	defaultChanBuffer = 100000
)

type WALFlushStats struct {
	FlushCount    atomic.Int64
	TotalFlushNs  atomic.Int64
	MaxFlushNs    atomic.Int64
	MinFlushNs    atomic.Int64
	LastFlushNs   atomic.Int64
	TotalCmdCount atomic.Int64 // 累计处理的命令数量
}

func (s *WALFlushStats) RecordFlush(duration time.Duration, cmdCount int) {
	ns := duration.Nanoseconds()
	s.FlushCount.Add(1)
	s.TotalFlushNs.Add(ns)
	s.LastFlushNs.Store(ns)
	s.TotalCmdCount.Add(int64(cmdCount))

	// 更新最大耗时
	for {
		old := s.MaxFlushNs.Load()
		if old >= ns || s.MaxFlushNs.CompareAndSwap(old, ns) {
			break
		}
	}

	// 更新最小耗时（首次设置）
	for {
		old := s.MinFlushNs.Load()
		if old > 0 && old <= ns {
			break
		}
		if s.MinFlushNs.CompareAndSwap(old, ns) {
			break
		}
	}
}

func (s *WALFlushStats) AvgFlushMs() float64 {
	count := s.FlushCount.Load()
	if count == 0 {
		return 0
	}
	return float64(s.TotalFlushNs.Load()) / float64(count) / 1e6
}

func (s *WALFlushStats) AvgCmdPerFlush() float64 {
	flushCount := s.FlushCount.Load()
	if flushCount == 0 {
		return 0
	}
	return float64(s.TotalCmdCount.Load()) / float64(flushCount)
}

func (s *WALFlushStats) String() string {
	count := s.FlushCount.Load()
	if count == 0 {
		return "WALFlushStats: no flush recorded"
	}
	return fmt.Sprintf("WALFlushStats{flushCount=%d, totalCmds=%d, avgCmds/flush=%.1f, avg=%.3fms, min=%.3fms, max=%.3fms, last=%.3fms}",
		count,
		s.TotalCmdCount.Load(),
		s.AvgCmdPerFlush(),
		s.AvgFlushMs(),
		float64(s.MinFlushNs.Load())/1e6,
		float64(s.MaxFlushNs.Load())/1e6,
		float64(s.LastFlushNs.Load())/1e6,
	)
}

// WALRecord 一条 WAL 记录。序列化由调用方完成，WAL 层不关心内容。
type WALRecord struct {
	MarketID string
	SeqID    uint64
	Data     []byte
}

// WriteTask 一次 AppendBatch 提交对应一个 task（批次粒度）。
type WriteTask struct {
	Records []WALRecord
	Done    chan<- error
	isFlush bool // 是否为 flush 任务（不写入数据，只触发刷盘）
}

type WALEngine struct {
	db *grocksdb.DB
	wo *grocksdb.WriteOptions

	// Group Commit 机制
	batchChan  chan *WriteTask
	waitStopMu sync.WaitGroup
	stopChan   chan struct{}

	// 刷盘统计
	FlushStats *WALFlushStats
}

func NewWALEngine(dbPath string) (*WALEngine, error) {
	// 关键 WAL 配置
	opts := grocksdb.NewDefaultOptions()
	opts.SetCreateIfMissing(true)
	opts.SetManualWALFlush(true)
	opts.SetAtomicFlush(false)
	// 触发切换的文件大小（默认 1GB，交易场景建议调小）: 256MB
	opts.SetMaxLogFileSize(256 * 1024 * 1024)

	// 保留文件数（建议 2-3，主从复制场景可能需要更大）
	opts.SetKeepLogFileNum(2)

	// 每写入 64KB 强制刷盘（平衡性能与安全）
	opts.SetWALBytesPerSync(65536)

	// 写缓冲区 64MB（批量写入磁盘）
	opts.SetWriteBufferSize(64 * 1024 * 1024)

	opts.SetUseFsync(false)

	db, err := grocksdb.OpenDb(opts, dbPath)
	if err != nil {
		return nil, err
	}

	walEngine := &WALEngine{
		db:         db,
		batchChan:  make(chan *WriteTask, defaultChanBuffer),
		stopChan:   make(chan struct{}),
		FlushStats: &WALFlushStats{},
	}

	// 初始化写选项（单次写入用）
	walEngine.wo = grocksdb.NewDefaultWriteOptions()

	// 交给 Group Commit 控制
	walEngine.wo.SetSync(false)

	// 启动 Group Commit 协程
	walEngine.startGroupCommitter()

	return walEngine, nil
}

func (e *WALEngine) startGroupCommitter() {
	// 确保关闭的时候，等待该函数执行完毕
	e.waitStopMu.Add(1)

	c := &groupCommitter{
		db:        e.db,
		wo:        e.wo,
		batchChan: e.batchChan,
		stopChan:  e.stopChan,
		stats:     e.FlushStats,
		batch:     grocksdb.NewWriteBatch(),
	}

	go func() {
		defer e.waitStopMu.Done()
		defer c.batch.Destroy()
		c.run()
	}()
}

// groupCommitter 攒批 + group commit 的状态机，单协程运行。
type groupCommitter struct {
	db        *grocksdb.DB
	wo        *grocksdb.WriteOptions
	batchChan chan *WriteTask
	stopChan  chan struct{}
	stats     *WALFlushStats

	batch          *grocksdb.WriteBatch
	pendingTasks   []*WriteTask
	pendingRecords int
}

// run 是 committer 的主循环：收到任务后攒批，攒满或超时即刷盘。
func (c *groupCommitter) run() {
	for {
		select {
		case <-c.stopChan:
			c.shutdownDrain()
			return
		case task := <-c.batchChan:
			// 处理 flush 任务：触发刷盘但不写入数据
			if task.isFlush {
				c.flush()
				task.Done <- nil
				continue
			}

			c.addTask(task)
			if !c.gather() {
				return
			}
			c.flush()
		}
	}
}

// gather 继续收取 channel 中已到达的任务，
// 直到满 MaxBatchSize 条或等待超过 MaxFlushDelay。
// 返回 false 表示收到停止信号且已排空，调用方应直接退出。
func (c *groupCommitter) gather() bool {
	timer := time.NewTimer(MaxFlushDelay)
	defer timer.Stop()

	for c.pendingRecords < MaxBatchSize {
		select {
		case t2 := <-c.batchChan:
			if t2.isFlush {
				c.flush()
				t2.Done <- nil
				continue
			}
			c.addTask(t2)
		case <-timer.C:
			return true
		case <-c.stopChan:
			c.shutdownDrain()
			return false
		}
	}
	return true
}

// addTask 把一个任务的记录追加进当前批次。
func (c *groupCommitter) addTask(task *WriteTask) {
	for _, rec := range task.Records {
		c.batch.Put(walKey(rec.MarketID, rec.SeqID), rec.Data)
	}
	c.pendingTasks = append(c.pendingTasks, task)
	c.pendingRecords += len(task.Records)
}

// flush 落盘当前批次，并通知所有等待的调用方。
func (c *groupCommitter) flush() {
	if c.pendingRecords == 0 {
		return
	}

	start := time.Now()
	err := c.db.Write(c.wo, c.batch)
	if err == nil {
		err = c.db.FlushWAL(true)
	}

	// 记录刷盘耗时统计
	c.stats.RecordFlush(time.Since(start), c.pendingRecords)

	for _, task := range c.pendingTasks {
		select {
		case task.Done <- err:
			// 成功通知
		default:
			// 接收方已离开（超时或取消），不阻塞后续 tasks
		}
	}

	c.batch.Clear()
	c.pendingTasks = c.pendingTasks[:0]
	c.pendingRecords = 0
}

// shutdownDrain 关闭前排空 channel 中剩余的任务并全部落盘。
// 调用方（engine）保证此时已没有生产者在写入。
func (c *groupCommitter) shutdownDrain() {
	for {
		select {
		case task := <-c.batchChan:
			if task.isFlush {
				continue
			}
			c.addTask(task)
			if c.pendingRecords >= MaxBatchSize {
				c.flush()
			}
		default:
			c.flush()
			return
		}
	}
}

// AppendBatch 提交一批记录，阻塞到这批记录全部 durable 才返回。
// 一批要么全部落盘要么全部失败，不存在部分成功。
func (e *WALEngine) AppendBatch(records []WALRecord) error {
	if len(records) == 0 {
		return nil
	}

	done := make(chan error, 1)
	task := &WriteTask{Records: records, Done: done}

	select {
	case <-e.stopChan:
		return common.ErrWALShutdown // 拒绝新写入
	case e.batchChan <- task:
		select {
		case err := <-done:
			return err
		case <-e.stopChan:
			// 关闭竞态：任务可能已被 shutdownDrain 落盘，也可能没有。
			// 调用方（engine）在关闭 WAL 前会先停掉所有生产者，正常路径走不到这里。
			return common.ErrWALShutdown
		}
	case <-time.After(100 * time.Millisecond):
		return common.ErrWALTimeout
	}
}

// Flush 强制刷盘并等待完成（用于测试和优雅关闭）
func (e *WALEngine) Flush() error {
	done := make(chan error, 1)
	task := &WriteTask{Done: done, isFlush: true}

	select {
	case <-e.stopChan:
		return common.ErrWALShutdown
	case e.batchChan <- task:
		select {
		case err := <-done:
			return err
		case <-e.stopChan:
			return common.ErrWALShutdown
		}
	case <-time.After(100 * time.Millisecond):
		return common.ErrWALTimeout
	}
}

// ReadLogs 读取指定市场中 seqID 大于 lastProcessedSeq 的日志
func (e *WALEngine) ReadLogs(marketID string, lastProcessedSeq uint64, handler func(seqID uint64, value []byte)) error {
	ro := grocksdb.NewDefaultReadOptions()
	defer ro.Destroy()

	iter := e.db.NewIterator(ro)
	defer iter.Close()

	prefix := walKeyPrefix(marketID)
	if lastProcessedSeq > 0 {
		startKey := walKey(marketID, lastProcessedSeq+1)
		iter.Seek(startKey)
	} else {
		iter.Seek(prefix)
	}

	for ; iter.Valid(); iter.Next() {
		keyBytes := iter.Key().Data()

		// 离开当前市场的 keyspace，停止
		if !bytes.HasPrefix(keyBytes, prefix) {
			break
		}

		seq := seqFromWALKey(keyBytes)

		//double check
		if seq <= lastProcessedSeq {
			continue
		}

		handler(seq, iter.Value().Data())
	}

	return iter.Err()
}

// Close 关闭 WAL 引擎，停止 group committer 并关闭数据库
func (e *WALEngine) Close() {
	close(e.stopChan)
	e.waitStopMu.Wait()
	e.db.Close()
}

// walKeyPrefix 返回指定市场的 key 前缀：[2字节大端 marketID 长度][marketID]
func walKeyPrefix(marketID string) []byte {
	prefix := make([]byte, 2+len(marketID))
	binary.BigEndian.PutUint16(prefix, uint16(len(marketID)))
	copy(prefix[2:], marketID)
	return prefix
}

// walKey 编码 (marketID, seqID) 复合 key：[2字节大端 marketID 长度][marketID][8字节大端 seqID]
// 大端序保证同一市场内按 seqID 升序排列
func walKey(marketID string, seqID uint64) []byte {
	key := walKeyPrefix(marketID)
	var seq [8]byte
	binary.BigEndian.PutUint64(seq[:], seqID)
	return append(key, seq[:]...)
}

// seqFromWALKey 从复合 key 中解析 seqID（最后 8 字节）
func seqFromWALKey(key []byte) uint64 {
	return binary.BigEndian.Uint64(key[len(key)-8:])
}

// WALEntry WAL 条目
type WALEntry struct {
	SeqID uint64
	Data  []byte
}

// LastOffset 返回指定市场 WAL 中最后一条记录的 seqID
func (e *WALEngine) LastOffset(marketID string) uint64 {
	ro := grocksdb.NewDefaultReadOptions()
	defer ro.Destroy()

	iter := e.db.NewIterator(ro)
	defer iter.Close()

	prefix := walKeyPrefix(marketID)

	// 定位到该市场 keyspace 的末尾
	iter.Seek(walKey(marketID, math.MaxUint64))
	if !iter.Valid() {
		iter.SeekToLast()
	} else if !bytes.HasPrefix(iter.Key().Data(), prefix) {
		iter.Prev()
	}

	if iter.Valid() && bytes.HasPrefix(iter.Key().Data(), prefix) {
		return seqFromWALKey(iter.Key().Data())
	}
	return 0
}

// ReadRange 读取指定市场 start 到 end 之间的数据（包含 start 和 end）
func (e *WALEngine) ReadRange(marketID string, start, end uint64) ([]*WALEntry, error) {
	if start > end {
		return nil, fmt.Errorf("start %d is greater than end %d", start, end)
	}

	ro := grocksdb.NewDefaultReadOptions()
	defer ro.Destroy()

	iter := e.db.NewIterator(ro)
	defer iter.Close()

	entries := make([]*WALEntry, 0, end-start+1)

	// 定位到 start
	prefix := walKeyPrefix(marketID)
	iter.Seek(walKey(marketID, start))

	for ; iter.Valid(); iter.Next() {
		keyBytes := iter.Key().Data()

		// 离开当前市场的 keyspace，停止
		if !bytes.HasPrefix(keyBytes, prefix) {
			break
		}

		seq := seqFromWALKey(keyBytes)

		// 超出 end 范围，停止
		if seq > end {
			break
		}

		// 复制数据（iter 的数据在 iter.Next() 后会被覆盖）
		value := iter.Value().Data()
		data := make([]byte, len(value))
		copy(data, value)

		entries = append(entries, &WALEntry{
			SeqID: seq,
			Data:  data,
		})
	}

	if err := iter.Err(); err != nil {
		return nil, err
	}

	return entries, nil
}

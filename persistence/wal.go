package persistence

import (
	"bytes"
	"encoding/binary"
	"fmt"
	"math"
	"sync"
	"sync/atomic"
	"time"

	"github.com/linxGnu/grocksdb"
	"orderbook-wal-lab/common"
)

const (
	// defaultBatchSize 批量刷盘的阈值
	defaultBatchSize = 1000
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

// WALCallback WAL 刷盘完成后的回调函数
type WALCallback func(seqID uint64, err error)

type WriteTask struct {
	Key      []byte // 复合 key：walKey(marketID, seqID)
	SeqID    uint64 // 用于回调通知
	Data     []byte
	Done     chan<- error
	Callback WALCallback // 异步回调函数
	isFlush  bool        // 是否为 flush 任务（不写入数据，只触发刷盘）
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

	go func() {
		defer e.waitStopMu.Done()

		batch := grocksdb.NewWriteBatch()
		defer batch.Destroy()

		// 5ms 强制刷盘
		ticker := time.NewTicker(50 * time.Millisecond)
		defer ticker.Stop()

		pendingTasks := make([]*WriteTask, 0, defaultBatchSize)

		flush := func() {
			if len(batch.Data()) == 0 {
				return
			}

			start := time.Now()
			// 达到批量阈值，写入数据
			err := e.db.Write(e.wo, batch)
			if err == nil {
				err = e.db.FlushWAL(true) // 复用 err，记录实际错误
			}
			duration := time.Since(start)

			// 记录刷盘耗时统计
			e.FlushStats.RecordFlush(duration, len(pendingTasks))

			for _, task := range pendingTasks {
				// 异步回调优先（如果设置了 Callback）
				if task.Callback != nil {
					go task.Callback(task.SeqID, err)
				}
				// 同步通知（兼容旧的 Append 接口）
				select {
				case task.Done <- err:
					// 成功通知
				default:
					// 接收方已离开（超时或取消），记录日志
					// 不阻塞后续 tasks
				}
			}

			batch.Clear()
			pendingTasks = pendingTasks[:0]
		}

		for {
			select {
			case <-e.stopChan:
				close(e.batchChan) // 关闭 channel，让 Append 感知到
				// 先把 channel 里剩下的都读出来
				for len(e.batchChan) > 0 {
					task := <-e.batchChan
					if !task.isFlush {
						batch.Put(task.Key, task.Data)
					}
					pendingTasks = append(pendingTasks, task)
					if len(pendingTasks) >= defaultBatchSize {
						flush()
					}
				}
				flush()
				return
			case task := <-e.batchChan:
				// 处理 flush 任务：触发刷盘但不写入数据
				if task.isFlush {
					flush()
					task.Done <- nil
					continue
				}
				batch.Put(task.Key, task.Data)
				pendingTasks = append(pendingTasks, task)
				if len(pendingTasks) >= defaultBatchSize {
					flush()
				}
			case <-ticker.C:
				flush()
				break
			}
		}
	}()
}

// Append 写入并等待刷盘完成（同步接口）
func (e *WALEngine) Append(marketID string, seqID uint64, data []byte) error {
	done := make(chan error, 1)
	task := &WriteTask{Key: walKey(marketID, seqID), SeqID: seqID, Data: data, Done: done}
	select {
	case <-e.stopChan:
		return common.ErrWALShutdown // 拒绝新写入
	case e.batchChan <- task:
		// 同时监听 WAL 关闭信号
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

// AppendAsync 异步写入 WAL，刷盘完成后通过回调通知
// callback 会在后台 goroutine 中被调用，注意线程安全
func (e *WALEngine) AppendAsync(marketID string, seqID uint64, data []byte, callback WALCallback) error {
	task := &WriteTask{
		Key:      walKey(marketID, seqID),
		SeqID:    seqID,
		Data:     data,
		Done:     make(chan error, 1), // 仍需 Done 防止阻塞
		Callback: callback,
	}
	select {
	case <-e.stopChan:
		return common.ErrWALShutdown
	case e.batchChan <- task:
		return nil // 立即返回，不等待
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

// 写入+刷盘
func (e *WALEngine) AppendAndFlush(marketID string, seqID uint64, data []byte) error {
	batch := grocksdb.NewWriteBatch()
	defer batch.Destroy()

	batch.Put(walKey(marketID, seqID), data)

	// 使用 Sync 写选项（立即 fsync，最慢但最安全）
	woSync := grocksdb.NewDefaultWriteOptions()
	woSync.SetSync(true)
	defer woSync.Destroy()

	return e.db.Write(woSync, batch)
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

// WALBatch WAL 批量写入缓冲区（单线程使用）
type WALBatch struct {
	batch *grocksdb.WriteBatch
	size  int
}

// NewWALBatch 创建新的 WAL 批量缓冲区
func NewWALBatch() *WALBatch {
	return &WALBatch{
		batch: grocksdb.NewWriteBatch(),
	}
}

// Append 添加命令到批量缓冲区
func (b *WALBatch) Append(marketID string, seqID uint64, data []byte) error {
	if b.batch == nil {
		b.batch = grocksdb.NewWriteBatch()
	}
	b.batch.Put(walKey(marketID, seqID), data)
	b.size++
	return nil
}

// Size 返回当前缓冲区中的命令数量
func (b *WALBatch) Size() int {
	return b.size
}

// Flush 将缓冲区写入 WAL 并刷盘
func (b *WALBatch) Flush(engine *WALEngine) error {
	if b.size == 0 {
		return nil
	}

	// 使用 Sync 写选项立即刷盘
	woSync := grocksdb.NewDefaultWriteOptions()
	woSync.SetSync(true)
	defer woSync.Destroy()

	err := engine.db.Write(woSync, b.batch)
	if err != nil {
		return err
	}

	// 清空缓冲区
	b.batch.Clear()
	b.size = 0
	return nil
}

// Destroy 销毁批量缓冲区
func (b *WALBatch) Destroy() {
	if b.batch != nil {
		b.batch.Destroy()
	}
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

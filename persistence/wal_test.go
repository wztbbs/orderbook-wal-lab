package persistence

import (
	"fmt"
	"path/filepath"
	"sync"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func newTestWALEngine(t *testing.T) (*WALEngine, string) {
	t.Helper()
	dir := filepath.Join(t.TempDir(), "wal")
	engine, err := NewWALEngine(dir)
	require.NoError(t, err)
	return engine, dir
}

func TestWALEngine_AppendBatchAndReadLogs(t *testing.T) {
	engine, _ := newTestWALEngine(t)
	defer engine.Close()

	records := make([]WALRecord, 10)
	for i := range records {
		records[i] = WALRecord{
			MarketID: "BTC-USDT",
			SeqID:    uint64(i + 1),
			Data:     []byte(fmt.Sprintf("cmd-%d", i+1)),
		}
	}

	// AppendBatch 返回时数据必须已 durable
	require.NoError(t, engine.AppendBatch(records))

	// 全量读回，顺序和内容是完整
	var got []WALRecord
	err := engine.ReadLogs("BTC-USDT", 0, func(seqID uint64, value []byte) {
		data := make([]byte, len(value))
		copy(data, value)
		got = append(got, WALRecord{MarketID: "BTC-USDT", SeqID: seqID, Data: data})
	})
	require.NoError(t, err)
	require.Len(t, got, 10)
	for i, rec := range got {
		assert.Equal(t, uint64(i+1), rec.SeqID)
		assert.Equal(t, fmt.Sprintf("cmd-%d", i+1), string(rec.Data))
	}

	// 从断点续读：跳过前 5 条
	got = got[:0]
	err = engine.ReadLogs("BTC-USDT", 5, func(seqID uint64, value []byte) {
		got = append(got, WALRecord{SeqID: seqID})
	})
	require.NoError(t, err)
	require.Len(t, got, 5)
	assert.Equal(t, uint64(6), got[0].SeqID)

	assert.Equal(t, uint64(10), engine.LastOffset("BTC-USDT"))
	assert.Equal(t, uint64(0), engine.LastOffset("NO-SUCH-MARKET"))
}

func TestWALEngine_ConcurrentAppendBatch(t *testing.T) {
	engine, dir := newTestWALEngine(t)

	const writers = 8
	const batchesPerWriter = 25
	const batchSize = 4

	var wg sync.WaitGroup
	for w := 0; w < writers; w++ {
		wg.Add(1)
		go func(w int) {
			defer wg.Done()
			marketID := fmt.Sprintf("MKT-%d", w)
			seq := uint64(1)
			for b := 0; b < batchesPerWriter; b++ {
				records := make([]WALRecord, batchSize)
				for i := range records {
					records[i] = WALRecord{MarketID: marketID, SeqID: seq, Data: []byte("x")}
					seq++
				}
				assert.NoError(t, engine.AppendBatch(records))
			}
		}(w)
	}
	wg.Wait()

	// 不 Flush 直接 Close，committer 的 shutdownDrain 必须兜底
	engine.Close()

	// 重新打开，校验每个市场一条不少
	engine, err := NewWALEngine(dir)
	require.NoError(t, err)
	defer engine.Close()

	for w := 0; w < writers; w++ {
		marketID := fmt.Sprintf("MKT-%d", w)
		count := 0
		require.NoError(t, engine.ReadLogs(marketID, 0, func(seqID uint64, value []byte) {
			count++
		}))
		assert.Equal(t, batchesPerWriter*batchSize, count, "market %s", marketID)
		assert.Equal(t, uint64(batchesPerWriter*batchSize), engine.LastOffset(marketID))
	}
}

func TestWALEngine_AppendBatchEmpty(t *testing.T) {
	engine, _ := newTestWALEngine(t)
	defer engine.Close()

	assert.NoError(t, engine.AppendBatch(nil))
	assert.NoError(t, engine.AppendBatch([]WALRecord{}))
}

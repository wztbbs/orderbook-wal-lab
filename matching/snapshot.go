package matching

import (
	"encoding/json"
	"fmt"
	"hash/crc32"
	"io"
	"os"
	"path/filepath"

	"github.com/quagmt/udecimal"
	"orderbook-wal-lab/common"
	"orderbook-wal-lab/matching/protocol"
)

// OrderBookSnapshot contains the full state of a single OrderBook.
type OrderBookSnapshot struct {
	MarketID     string `json:"market_id"`
	SeqID        uint64 `json:"seq_id"`          // Current BookLog sequence ID
	LastCmdSeqID uint64 `json:"last_cmd_seq_id"` // Last processed command sequence ID from MQ
	TradeID      uint64 `json:"trade_id"`        // Current Trade sequence ID
	// EventChainHash is the event hash-chain head at snapshot time; replay
	// re-rolls the chain from this anchor and downstream compares the result.
	EventChainHash uint64                  `json:"event_chain_hash"`
	Bids           []*common.Order         `json:"bids"` // Ordered list of bids (best price first)
	Asks           []*common.Order         `json:"asks"` // Ordered list of asks (best price first)
	State          protocol.OrderBookState `json:"state"`
	MinLotSize     udecimal.Decimal        `json:"min_lot_size"`
}

// SnapshotMetadata holds the global metadata for a snapshot (stored in metadata.json).
type SnapshotMetadata struct {
	SchemaVersion      int    `json:"schema_version"`         // Snapshot schema version for backward compatibility
	Timestamp          int64  `json:"timestamp"`              // Unix Nano
	GlobalLastCmdSeqID uint64 `json:"global_last_cmd_seq_id"` // Global MQ offset to resume from (max of all markets)
	EngineVersion      string `json:"engine_version"`         // Engine version
	SnapshotChecksum   uint32 `json:"snapshot_checksum"`      // CRC32 of the entire snapshot.bin file
}

// SnapshotFileFooter is the footer structure stored at the end of snapshot.bin.
// Layout: [BinaryData...][FooterJSON][FooterLength(4 bytes)]
type SnapshotFileFooter struct {
	Markets []MarketSegment `json:"markets"` // Index of market data in this file
}

// MarketSegment contains metadata for a specific market's data within the snapshot binary file.
type MarketSegment struct {
	MarketID string `json:"market_id"`
	Offset   int64  `json:"offset"`   // Start offset in snapshot.bin (relative to file start)
	Length   int64  `json:"length"`   // Length in bytes
	Checksum uint32 `json:"checksum"` // CRC32 Checksum of this segment
}

// calculateFileCRC32 calculates the CRC32 checksum of a file.
func calculateFileCRC32(filePath string) (uint32, error) {
	f, err := os.Open(filePath)
	if err != nil {
		return 0, err
	}
	defer f.Close()

	hash := crc32.NewIEEE()
	if _, err := io.Copy(hash, f); err != nil {
		return 0, err
	}
	return hash.Sum32(), nil
}

// snapshotGenerations is the number of snapshot generations kept on disk.
// Two rotating generations guarantee at least one complete snapshot survives
// a crash at any point of the write/swap process.
const snapshotGenerations = 2

// snapshotGenDir returns the directory of snapshot generation gen under baseDir.
func snapshotGenDir(baseDir string, gen int) string {
	return filepath.Join(baseDir, fmt.Sprintf("snapshot.%d", gen))
}

// snapshotTmpDir returns the staging directory used while writing generation gen.
func snapshotTmpDir(baseDir string, gen int) string {
	return snapshotGenDir(baseDir, gen) + ".tmp"
}

// loadAndVerifySnapshotMeta reads metadata.json in dir and verifies the
// whole-file CRC of snapshot.bin against it. It returns an error if the
// generation is missing, incomplete, or corrupted.
func loadAndVerifySnapshotMeta(dir string) (*SnapshotMetadata, error) {
	metaBytes, err := os.ReadFile(filepath.Join(dir, "metadata.json"))
	if err != nil {
		return nil, err
	}

	var meta SnapshotMetadata
	if err := json.Unmarshal(metaBytes, &meta); err != nil {
		return nil, err
	}

	checksum, err := calculateFileCRC32(filepath.Join(dir, "snapshot.bin"))
	if err != nil {
		return nil, err
	}
	if checksum != meta.SnapshotChecksum {
		return nil, fmt.Errorf("snapshot checksum mismatch in %s", dir)
	}

	return &meta, nil
}

// findLatestSnapshot scans all generations under baseDir and returns the valid
// one with the largest GlobalLastCmdSeqID. Corrupted or incomplete generations
// are skipped, giving automatic fallback to an older generation.
func findLatestSnapshot(baseDir string) (gen int, dir string, meta *SnapshotMetadata, ok bool) {
	for g := 0; g < snapshotGenerations; g++ {
		d := snapshotGenDir(baseDir, g)
		m, err := loadAndVerifySnapshotMeta(d)
		if err != nil {
			continue
		}
		if meta == nil || m.GlobalLastCmdSeqID > meta.GlobalLastCmdSeqID {
			gen, dir, meta, ok = g, d, m, true
		}
	}
	return gen, dir, meta, ok
}

// cleanupStaleSnapshotTmp removes staging directories left behind by a crash
// in the middle of TakeSnapshot.
func cleanupStaleSnapshotTmp(baseDir string) {
	for g := 0; g < snapshotGenerations; g++ {
		_ = os.RemoveAll(snapshotTmpDir(baseDir, g))
	}
}

// writeFileSync writes data to path and fsyncs it before returning.
func writeFileSync(path string, data []byte, perm os.FileMode) error {
	f, err := os.OpenFile(path, os.O_WRONLY|os.O_CREATE|os.O_TRUNC, perm)
	if err != nil {
		return err
	}
	if _, err := f.Write(data); err != nil {
		_ = f.Close()
		return err
	}
	if err := f.Sync(); err != nil {
		_ = f.Close()
		return err
	}
	return f.Close()
}

// fsyncDir fsyncs a directory so that file creations/renames in it are durable.
func fsyncDir(dir string) error {
	d, err := os.Open(dir)
	if err != nil {
		return err
	}
	defer d.Close()
	return d.Sync()
}

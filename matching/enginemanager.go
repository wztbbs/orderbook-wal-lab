package matching

import "sync"

// EngineManager 多币对引擎管理器
// 管理多个交易对的撮合引擎
type EngineManager struct {
	matchingEngine map[string]*MatchingEngine

	mu sync.RWMutex
}

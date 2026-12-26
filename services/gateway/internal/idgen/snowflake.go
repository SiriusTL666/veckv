package idgen

import (
	"fmt"
	"sync"
	"time"
)

const (
	epochMilliseconds int64 = 1767225600000 // 2026-01-01 UTC
	nodeBits                = 10
	sequenceBits            = 12
	maxNodeID               = 1<<nodeBits - 1
	maxSequence             = 1<<sequenceBits - 1
)

type Snowflake struct {
	mu       sync.Mutex
	nodeID   uint16
	lastTime int64
	sequence uint16
	now      func() time.Time
}

func New(nodeID uint16) (*Snowflake, error) {
	if nodeID > maxNodeID {
		return nil, fmt.Errorf("node ID must be between 0 and %d", maxNodeID)
	}
	return &Snowflake{nodeID: nodeID, now: time.Now}, nil
}

func (generator *Snowflake) Next() (uint64, error) {
	generator.mu.Lock()
	defer generator.mu.Unlock()

	currentTime := generator.now().UnixMilli()
	if currentTime < generator.lastTime {
		return 0, fmt.Errorf("system clock moved backwards by %dms", generator.lastTime-currentTime)
	}

	if currentTime == generator.lastTime {
		if generator.sequence == maxSequence {
			for currentTime <= generator.lastTime {
				time.Sleep(time.Millisecond)
				currentTime = generator.now().UnixMilli()
			}
			generator.sequence = 0
		} else {
			generator.sequence++
		}
	} else {
		generator.sequence = 0
	}

	if currentTime < epochMilliseconds {
		return 0, fmt.Errorf("system clock is earlier than the Snowflake epoch")
	}
	if currentTime-epochMilliseconds >= 1<<41 {
		return 0, fmt.Errorf("system clock is outside the Snowflake timestamp range")
	}

	generator.lastTime = currentTime
	return uint64(currentTime-epochMilliseconds)<<(nodeBits+sequenceBits) |
		uint64(generator.nodeID)<<sequenceBits |
		uint64(generator.sequence), nil
}

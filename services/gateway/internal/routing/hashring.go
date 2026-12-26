package routing

import (
	"crypto/sha256"
	"encoding/binary"
	"fmt"
	"sort"
	"strconv"
	"sync"
)

type HashRing struct {
	mu           sync.RWMutex
	virtualNodes int
	points       []uint64
	shards       map[uint64]string
}

func NewHashRing(virtualNodes int) (*HashRing, error) {
	if virtualNodes < 1 {
		return nil, fmt.Errorf("virtual node count must be positive")
	}
	return &HashRing{
		virtualNodes: virtualNodes,
		shards:       make(map[uint64]string),
	}, nil
}

func (ring *HashRing) Update(shardIDs []string) {
	ring.mu.Lock()
	defer ring.mu.Unlock()

	points := make([]uint64, 0, len(shardIDs)*ring.virtualNodes)
	shards := make(map[uint64]string, len(shardIDs)*ring.virtualNodes)
	orderedShards := append([]string(nil), shardIDs...)
	sort.Strings(orderedShards)

	for _, shardID := range orderedShards {
		for virtualNode := range ring.virtualNodes {
			point := hash(shardID + "#" + strconv.Itoa(virtualNode))
			points = append(points, point)
			shards[point] = shardID
		}
	}

	sort.Slice(points, func(left, right int) bool { return points[left] < points[right] })
	ring.points = points
	ring.shards = shards
}

func (ring *HashRing) Get(key string) (string, bool) {
	ring.mu.RLock()
	defer ring.mu.RUnlock()

	if len(ring.points) == 0 {
		return "", false
	}

	point := hash(key)
	index := sort.Search(len(ring.points), func(index int) bool { return ring.points[index] >= point })
	if index == len(ring.points) {
		index = 0
	}
	return ring.shards[ring.points[index]], true
}

func hash(value string) uint64 {
	digest := sha256.Sum256([]byte(value))
	return binary.BigEndian.Uint64(digest[:8])
}

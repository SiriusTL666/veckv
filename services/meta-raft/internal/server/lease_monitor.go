package server

import (
	"context"
	"encoding/json"
	"log"
	"sort"
	"sync"
	"time"

	"veckv/services/meta-raft/internal/raft"
	"veckv/services/meta-raft/internal/statemachine"
)

type leaseEntry struct {
	lastSeen time.Time
	ttl      time.Duration
}

// LeaseMonitor runs on every meta node, but only proposes CmdExpireNodes when this node
// is the Raft Leader. Using monotonic Leader clocks + Raft-replicated expiry commands
// keeps the state machine 100% deterministic across all 3 nodes.
type LeaseMonitor struct {
	mu            sync.Mutex
	node          *raft.Node
	sm            *statemachine.MetaStateMachine
	checkInterval time.Duration
	defaultTTL    time.Duration
	leases        map[string]leaseEntry
	stopCh        chan struct{}
	wg            sync.WaitGroup
}

func NewLeaseMonitor(sm *statemachine.MetaStateMachine, checkInterval, defaultTTL time.Duration) *LeaseMonitor {
	if checkInterval <= 0 {
		checkInterval = 1 * time.Second
	}
	if defaultTTL <= 0 {
		defaultTTL = 5 * time.Second
	}
	return &LeaseMonitor{
		sm:            sm,
		checkInterval: checkInterval,
		defaultTTL:    defaultTTL,
		leases:        make(map[string]leaseEntry),
		stopCh:        make(chan struct{}),
	}
}

func (m *LeaseMonitor) BindNode(node *raft.Node) {
	m.mu.Lock()
	m.node = node
	m.mu.Unlock()
}

// OnLeaderChange gives all currently-alive nodes a fresh grace period whenever a new
// Leader is elected so a Raft failover never triggers false data-node expirations.
func (m *LeaseMonitor) OnLeaderChange(isLeader bool, _ uint64) {
	if !isLeader {
		return
	}
	now := time.Now()
	alive := m.sm.AliveNodeTTLs()
	m.mu.Lock()
	for id, ttlSec := range alive {
		ttl := time.Duration(ttlSec) * time.Second
		if ttl <= 0 {
			ttl = m.defaultTTL
		}
		m.leases[id] = leaseEntry{lastSeen: now, ttl: ttl}
	}
	m.mu.Unlock()
}

// Touch refreshes a node's monotonic heartbeat deadline.
func (m *LeaseMonitor) Touch(nodeID string, ttl time.Duration) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if ttl <= 0 {
		if prev, ok := m.leases[nodeID]; ok && prev.ttl > 0 {
			ttl = prev.ttl
		} else {
			ttl = m.defaultTTL
		}
	}
	m.leases[nodeID] = leaseEntry{
		lastSeen: time.Now(),
		ttl:      ttl,
	}
}

func (m *LeaseMonitor) Start() {
	m.wg.Add(1)
	go m.loop()
}

func (m *LeaseMonitor) Stop() {
	close(m.stopCh)
	m.wg.Wait()
}

func (m *LeaseMonitor) loop() {
	defer m.wg.Done()
	ticker := time.NewTicker(m.checkInterval)
	defer ticker.Stop()

	for {
		select {
		case <-m.stopCh:
			return
		case <-ticker.C:
			m.scanOnce()
		}
	}
}

func (m *LeaseMonitor) scanOnce() {
	m.mu.Lock()
	node := m.node
	m.mu.Unlock()
	if node == nil {
		return
	}
	isLeader, _, _, _ := node.IsLeader()
	if !isLeader {
		return
	}

	aliveTTLs := m.sm.AliveNodeTTLs()
	if len(aliveTTLs) == 0 {
		return
	}

	now := time.Now()
	var expired []string

	m.mu.Lock()
	for id, ttlSec := range aliveTTLs {
		le, ok := m.leases[id]
		if !ok {
			ttl := time.Duration(ttlSec) * time.Second
			if ttl <= 0 {
				ttl = m.defaultTTL
			}
			m.leases[id] = leaseEntry{lastSeen: now, ttl: ttl}
			continue
		}
		if now.Sub(le.lastSeen) > le.ttl {
			expired = append(expired, id)
		}
	}
	m.mu.Unlock()

	if len(expired) == 0 {
		return
	}
	sort.Strings(expired)

	cmd := statemachine.Command{
		Type:        statemachine.CmdExpireNodes,
		ExpiredIDs:  expired,
		TimestampMs: now.UnixMilli(),
	}
	raw, _ := json.Marshal(cmd)

	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	if _, err := node.Propose(ctx, raw); err != nil {
		log.Printf("[lease-monitor] propose expire %v failed: %v", expired, err)
		return
	}

	log.Printf("[lease-monitor] expired dead nodes via Raft consensus: %v", expired)
	m.mu.Lock()
	for _, id := range expired {
		delete(m.leases, id)
	}
	m.mu.Unlock()
}

package raft

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"math/rand"
	"path/filepath"
	"sync"
	"testing"
	"time"

	"veckv/gen/go/metapb"
)

// ==================== In-Process Chaos Network Simulator ====================

type kvSM struct {
	mu   sync.RWMutex
	data map[string]string
}

func newKVSM() *kvSM { return &kvSM{data: make(map[string]string)} }

type kvCmd struct {
	K string `json:"k"`
	V string `json:"v"`
}

func (s *kvSM) Apply(raw []byte) ([]byte, error) {
	var c kvCmd
	if err := json.Unmarshal(raw, &c); err != nil {
		return nil, err
	}
	s.mu.Lock()
	s.data[c.K] = c.V
	s.mu.Unlock()
	return []byte(c.V), nil
}

func (s *kvSM) Snapshot() ([]byte, error) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return json.Marshal(s.data)
}

func (s *kvSM) Restore(b []byte) error {
	m := make(map[string]string)
	if err := json.Unmarshal(b, &m); err != nil {
		return err
	}
	s.mu.Lock()
	s.data = m
	s.mu.Unlock()
	return nil
}

func (s *kvSM) Get(k string) (string, bool) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	v, ok := s.data[k]
	return v, ok
}

// chaosNetwork simulates real network partitions, random packet drops, and latency jitter
// between Raft nodes so split-brain, Pre-Vote, and ReadIndex guarantees are tested deterministically.
type chaosNetwork struct {
	mu       sync.RWMutex
	nodes    map[string]*Node // addr -> *Node
	blocked  map[string]map[string]bool
	dropRate float64
	minDelay time.Duration
	maxDelay time.Duration
	rng      *rand.Rand
}

func newChaosNetwork() *chaosNetwork {
	return &chaosNetwork{
		nodes:   make(map[string]*Node),
		blocked: make(map[string]map[string]bool),
		rng:     rand.New(rand.NewSource(42)),
	}
}

func (net *chaosNetwork) register(addr string, n *Node) {
	net.mu.Lock()
	net.nodes[addr] = n
	net.mu.Unlock()
}

// isolate cuts all inbound and outbound traffic for the given node address.
func (net *chaosNetwork) isolate(addr string) {
	net.mu.Lock()
	defer net.mu.Unlock()
	for other := range net.nodes {
		if other == addr {
			continue
		}
		net.blockPairLocked(addr, other)
		net.blockPairLocked(other, addr)
	}
}

func (net *chaosNetwork) blockPairLocked(from, to string) {
	if net.blocked[from] == nil {
		net.blocked[from] = make(map[string]bool)
	}
	net.blocked[from][to] = true
}

// heal removes all network partitions so every node can reach every peer again.
func (net *chaosNetwork) heal() {
	net.mu.Lock()
	net.blocked = make(map[string]map[string]bool)
	net.mu.Unlock()
}

func (net *chaosNetwork) setUnreliable(dropRate float64, minDelay, maxDelay time.Duration) {
	net.mu.Lock()
	net.dropRate = dropRate
	net.minDelay = minDelay
	net.maxDelay = maxDelay
	net.mu.Unlock()
}

func (net *chaosNetwork) deliver(ctx context.Context, from, to string) (*Node, error) {
	net.mu.Lock()
	if net.blocked[from][to] {
		net.mu.Unlock()
		return nil, errors.New("network partitioned")
	}
	drop := net.dropRate > 0 && net.rng.Float64() < net.dropRate
	var delay time.Duration
	if net.maxDelay > net.minDelay {
		delay = net.minDelay + time.Duration(net.rng.Int63n(int64(net.maxDelay-net.minDelay)))
	} else {
		delay = net.minDelay
	}
	target := net.nodes[to]
	net.mu.Unlock()

	if delay > 0 {
		select {
		case <-time.After(delay):
		case <-ctx.Done():
			return nil, ctx.Err()
		}
	}
	if drop {
		return nil, errors.New("simulated packet drop")
	}
	if target == nil {
		return nil, errors.New("target node unreachable")
	}
	return target, nil
}

type chaosTransport struct {
	from string
	net  *chaosNetwork
}

func (t *chaosTransport) SendPreVote(ctx context.Context, peerAddr string, req *metapb.RequestVoteRequest) (*metapb.RequestVoteResponse, error) {
	target, err := t.net.deliver(ctx, t.from, peerAddr)
	if err != nil {
		return nil, err
	}
	return target.HandlePreVote(req), nil
}

func (t *chaosTransport) SendRequestVote(ctx context.Context, peerAddr string, req *metapb.RequestVoteRequest) (*metapb.RequestVoteResponse, error) {
	target, err := t.net.deliver(ctx, t.from, peerAddr)
	if err != nil {
		return nil, err
	}
	return target.HandleRequestVote(req), nil
}

func (t *chaosTransport) SendAppendEntries(ctx context.Context, peerAddr string, req *metapb.AppendEntriesRequest) (*metapb.AppendEntriesResponse, error) {
	target, err := t.net.deliver(ctx, t.from, peerAddr)
	if err != nil {
		return nil, err
	}
	return target.HandleAppendEntries(req), nil
}

func (t *chaosTransport) SendInstallSnapshot(ctx context.Context, peerAddr string, req *metapb.InstallSnapshotRequest) (*metapb.InstallSnapshotResponse, error) {
	target, err := t.net.deliver(ctx, t.from, peerAddr)
	if err != nil {
		return nil, err
	}
	return target.HandleInstallSnapshot(req), nil
}

type chaosCluster struct {
	net   *chaosNetwork
	ids   []string
	nodes map[string]*Node
	sms   map[string]*kvSM
}

func newChaosCluster(t *testing.T, n int) *chaosCluster {
	t.Helper()
	net := newChaosNetwork()
	peers := make(map[string]string, n)
	ids := make([]string, n)
	for i := 0; i < n; i++ {
		id := fmt.Sprintf("meta-%d", i+1)
		ids[i] = id
		peers[id] = id
	}

	c := &chaosCluster{
		net:   net,
		ids:   ids,
		nodes: make(map[string]*Node, n),
		sms:   make(map[string]*kvSM, n),
	}
	baseDir := t.TempDir()
	for _, id := range ids {
		sm := newKVSM()
		node, err := NewNode(Config{
			NodeID:             id,
			AdvertiseAddr:      id,
			Peers:              peers,
			DataDir:            filepath.Join(baseDir, id),
			ElectionTimeoutMin: 150 * time.Millisecond,
			ElectionTimeoutMax: 300 * time.Millisecond,
			HeartbeatInterval:  40 * time.Millisecond,
			RPCTimeout:         200 * time.Millisecond,
			SnapshotThreshold:  100,
		}, sm, &chaosTransport{from: id, net: net}, nil)
		if err != nil {
			t.Fatalf("NewNode %s: %v", id, err)
		}
		c.nodes[id] = node
		c.sms[id] = sm
		net.register(id, node)
	}
	for _, id := range ids {
		c.nodes[id].Start()
	}
	t.Cleanup(func() {
		for _, id := range ids {
			c.nodes[id].Stop()
		}
	})
	return c
}

func (c *chaosCluster) waitLeader(t *testing.T, exclude map[string]bool, timeout time.Duration) string {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		var leaders []string
		for _, id := range c.ids {
			if exclude[id] {
				continue
			}
			if ok, _, _, _ := c.nodes[id].IsLeader(); ok {
				leaders = append(leaders, id)
			}
		}
		if len(leaders) == 1 {
			return leaders[0]
		}
		time.Sleep(25 * time.Millisecond)
	}
	t.Fatalf("timed out waiting for leader")
	return ""
}

func mustEncodeKV(k, v string) []byte {
	b, _ := json.Marshal(kvCmd{K: k, V: v})
	return b
}

// ==================== Chaos Tests ====================

// TestPreVotePreventsDisruptiveTermSpike proves that a network-isolated follower running
// election timeouts repeatedly does NOT increment its Term and does NOT disrupt the healthy
// Leader when the partition heals (Raft dissertation §9.6).
func TestPreVotePreventsDisruptiveTermSpike(t *testing.T) {
	c := newChaosCluster(t, 3)
	leaderID := c.waitLeader(t, nil, 3*time.Second)
	initialTerm := c.nodes[leaderID].Status().Term

	var followerID string
	for _, id := range c.ids {
		if id != leaderID {
			followerID = id
			break
		}
	}

	// Isolate follower for ~900ms (3+ election timeout windows)
	c.net.isolate(followerID)
	time.Sleep(900 * time.Millisecond)

	// Isolated follower MUST NOT have bumped its Term thanks to Pre-Vote
	if gotTerm := c.nodes[followerID].Status().Term; gotTerm != initialTerm {
		t.Fatalf("Pre-Vote failed: isolated follower bumped term from %d to %d", initialTerm, gotTerm)
	}

	// Heal partition and confirm healthy Leader stays Leader at the EXACT SAME term
	c.net.heal()
	time.Sleep(400 * time.Millisecond)

	st := c.nodes[leaderID].Status()
	if st.Role != metapb.RaftRole_RAFT_LEADER || st.Term != initialTerm {
		t.Fatalf("rejoining follower disrupted healthy leader: want LEADER@term=%d, got %v@term=%d",
			initialTerm, st.Role, st.Term)
	}
	t.Logf("Pre-Vote verified: %s isolated 900ms and rejoined; %s remained Leader at unchanged term %d",
		followerID, leaderID, st.Term)
}

// TestSplitBrainPartitionLinearizableReadAndDirtyLogRollback simulates a classic split-brain:
//  1. Old Leader is partitioned into a 1-node minority.
//  2. Minority old Leader CANNOT commit dirty writes and ReadIndex REJECTS stale reads.
//  3. Majority (2 nodes) elects a new Leader and commits new values.
//  4. When healed, old Leader steps down, its uncommitted dirty entry is overwritten/rolled back,
//     and all 3 nodes converge on identical state.
func TestSplitBrainPartitionLinearizableReadAndDirtyLogRollback(t *testing.T) {
	c := newChaosCluster(t, 3)
	oldLeader := c.waitLeader(t, nil, 3*time.Second)
	term1 := c.nodes[oldLeader].Status().Term

	// Commit baseline key k1=v1 across all 3 nodes
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	_, err := c.nodes[oldLeader].Propose(ctx, mustEncodeKV("k1", "v1"))
	cancel()
	if err != nil {
		t.Fatalf("baseline Propose failed: %v", err)
	}

	// Partition oldLeader (minority=1) away from the other 2 nodes (majority=2)
	c.net.isolate(oldLeader)

	// 1. Majority side elects a new Leader with higher term
	newLeader := c.waitLeader(t, map[string]bool{oldLeader: true}, 3*time.Second)
	term2 := c.nodes[newLeader].Status().Term
	if term2 <= term1 {
		t.Fatalf("expected majority new leader term > %d, got %d", term1, term2)
	}

	// 2. Majority commits k1=v2 and k2=from-majority
	ctx2, cancel2 := context.WithTimeout(context.Background(), 2*time.Second)
	if _, err := c.nodes[newLeader].Propose(ctx2, mustEncodeKV("k1", "v2")); err != nil {
		cancel2()
		t.Fatalf("majority write k1=v2 failed: %v", err)
	}
	if _, err := c.nodes[newLeader].Propose(ctx2, mustEncodeKV("k2", "from-majority")); err != nil {
		cancel2()
		t.Fatalf("majority write k2 failed: %v", err)
	}
	cancel2()

	// 3. Minority oldLeader attempts to write a dirty uncommitted entry -> MUST FAIL (no quorum)
	dirtyCtx, dirtyCancel := context.WithTimeout(context.Background(), 350*time.Millisecond)
	_, dirtyErr := c.nodes[oldLeader].Propose(dirtyCtx, mustEncodeKV("dirty", "must-rollback"))
	dirtyCancel()
	if dirtyErr == nil {
		t.Fatalf("SAFETY VIOLATION: isolated minority leader committed a dirty write!")
	}

	// 4. Minority oldLeader attempts ReadIndex linearizable read -> MUST REJECT (no stale reads!)
	readCtx, readCancel := context.WithTimeout(context.Background(), 350*time.Millisecond)
	_, readErr := c.nodes[oldLeader].ReadIndex(readCtx)
	readCancel()
	if readErr == nil {
		t.Fatalf("LINEARIZABILITY VIOLATION: isolated minority leader allowed ReadIndex stale read!")
	}

	// 5. Majority newLeader ReadIndex MUST SUCCEED
	okReadCtx, okReadCancel := context.WithTimeout(context.Background(), 1*time.Second)
	if _, err := c.nodes[newLeader].ReadIndex(okReadCtx); err != nil {
		okReadCancel()
		t.Fatalf("expected ReadIndex to succeed on majority leader %s: %v", newLeader, err)
	}
	okReadCancel()

	// 6. Heal network partition -> oldLeader must step down, drop dirty log, and converge on v2
	c.net.heal()
	deadline := time.Now().Add(3 * time.Second)
	for time.Now().Before(deadline) {
		v1, ok1 := c.sms[oldLeader].Get("k1")
		v2, ok2 := c.sms[oldLeader].Get("k2")
		if ok1 && v1 == "v2" && ok2 && v2 == "from-majority" {
			break
		}
		time.Sleep(40 * time.Millisecond)
	}

	for _, id := range c.ids {
		v1, ok1 := c.sms[id].Get("k1")
		v2, ok2 := c.sms[id].Get("k2")
		if !ok1 || v1 != "v2" || !ok2 || v2 != "from-majority" {
			t.Fatalf("node %s diverged after partition heal: k1=%q(%v) k2=%q(%v)", id, v1, ok1, v2, ok2)
		}
		if dv, exists := c.sms[id].Get("dirty"); exists {
			t.Fatalf("node %s leaked rolled-back dirty key: %q", id, dv)
		}
	}
	t.Logf("Split-brain heal verified: oldLeader=%s stepped down, dirty log rolled back, all 3 converged on k1=v2", oldLeader)
}

// TestFiveNodeUnreliableNetworkConcurrentWrites runs a 5-node Raft cluster under 15% random
// packet drops + 5-20ms RPC jitter, concurrently writing 30 keys while isolating 2 nodes
// (3/5 quorum still intact), then healing and verifying 100% convergence across all 5 nodes.
func TestFiveNodeUnreliableNetworkConcurrentWrites(t *testing.T) {
	c := newChaosCluster(t, 5)
	c.net.setUnreliable(0.15, 5*time.Millisecond, 20*time.Millisecond)

	leaderID := c.waitLeader(t, nil, 4*time.Second)

	// Isolate 2 non-leader followers (3/5 majority remains healthy)
	var isolated []string
	for _, id := range c.ids {
		if id != leaderID && len(isolated) < 2 {
			isolated = append(isolated, id)
			c.net.isolate(id)
		}
	}

	// Submit 30 concurrent proposals across goroutines
	const totalWrites = 30
	var wg sync.WaitGroup
	errCh := make(chan error, totalWrites)
	for i := 0; i < totalWrites; i++ {
		wg.Add(1)
		go func(idx int) {
			defer wg.Done()
			k := fmt.Sprintf("key-%02d", idx)
			v := fmt.Sprintf("val-%02d", idx)
			for attempt := 0; attempt < 5; attempt++ {
				curLeader := c.waitLeader(t, nil, 3*time.Second)
				ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
				_, err := c.nodes[curLeader].Propose(ctx, mustEncodeKV(k, v))
				cancel()
				if err == nil {
					return
				}
				time.Sleep(50 * time.Millisecond)
			}
			errCh <- fmt.Errorf("write %s failed after retries", k)
		}(i)
	}
	wg.Wait()
	close(errCh)
	for err := range errCh {
		t.Fatal(err)
	}

	// Heal the 2 isolated followers and verify all 5 nodes converge on all 30 keys
	c.net.setUnreliable(0.0, 0, 0)
	c.net.heal()

	deadline := time.Now().Add(4 * time.Second)
	for time.Now().Before(deadline) {
		allSynced := true
		for _, id := range c.ids {
			for i := 0; i < totalWrites; i++ {
				v, ok := c.sms[id].Get(fmt.Sprintf("key-%02d", i))
				if !ok || v != fmt.Sprintf("val-%02d", i) {
					allSynced = false
					break
				}
			}
			if !allSynced {
				break
			}
		}
		if allSynced {
			t.Logf("5-node unreliable network chaos test passed: 30 concurrent writes converged across all 5 nodes")
			return
		}
		time.Sleep(50 * time.Millisecond)
	}
	t.Fatalf("5-node cluster failed to converge on all %d keys after healing", totalWrites)
}

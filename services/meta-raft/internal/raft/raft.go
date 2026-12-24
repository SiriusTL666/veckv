package raft

import (
	"context"
	"errors"
	"fmt"
	"log"
	"math/rand"
	"sync"
	"time"

	"veckv/gen/go/metapb"
)

var (
	ErrNotLeader   = errors.New("node is not raft leader")
	ErrStopped     = errors.New("raft node stopped")
	ErrApplyFailed = errors.New("proposal lost leadership before commit")
)

// ApplyResult is returned to the goroutine waiting on Propose().
type ApplyResult struct {
	Data []byte
	Err  error
}

// StateMachine is the deterministic state machine driven by committed Raft entries.
type StateMachine interface {
	Apply(command []byte) ([]byte, error)
	Snapshot() ([]byte, error)
	Restore(snapshot []byte) error
}

// PeerTransport abstracts inter-node Raft RPCs so both real gRPC and unit tests work seamlessly.
type PeerTransport interface {
	SendRequestVote(ctx context.Context, peerAddr string, req *metapb.RequestVoteRequest) (*metapb.RequestVoteResponse, error)
	SendAppendEntries(ctx context.Context, peerAddr string, req *metapb.AppendEntriesRequest) (*metapb.AppendEntriesResponse, error)
	SendInstallSnapshot(ctx context.Context, peerAddr string, req *metapb.InstallSnapshotRequest) (*metapb.InstallSnapshotResponse, error)
}

// Config configures a single Raft node.
type Config struct {
	NodeID             string
	AdvertiseAddr      string
	Peers              map[string]string // peerID -> grpcAddr (may include self)
	DataDir            string
	ElectionTimeoutMin time.Duration // default 300ms
	ElectionTimeoutMax time.Duration // default 600ms
	HeartbeatInterval  time.Duration // default 100ms
	RPCTimeout         time.Duration // default 800ms
	SnapshotThreshold  int           // compact log when len(log) exceeds threshold (default 500)
}

// Status captures a point-in-time snapshot of the node's Raft state for monitoring.
type Status struct {
	NodeID      string
	Role        metapb.RaftRole
	Term        uint64
	LeaderID    string
	LeaderAddr  string
	CommitIndex uint64
	LastApplied uint64
	LogLength   uint64
	PeersAlive  int32
}

type waitHandle struct {
	term uint64
	ch   chan ApplyResult
}

// Node implements the full Raft consensus protocol (Leader election, log replication,
// conflict fast-backup, WAL persistence, and snapshot compaction/installation).
type Node struct {
	applyMu sync.Mutex // strict lock order: applyMu -> mu (serializes all sm Apply/Snapshot/Restore)
	mu      sync.Mutex

	cfg       Config
	peerAddrs map[string]string // excludes self
	storage   *Storage
	sm        StateMachine
	transport PeerTransport
	rng       *rand.Rand

	// Persistent state on all servers
	currentTerm       uint64
	votedFor          string
	snapshotLastIndex uint64
	snapshotLastTerm  uint64
	log               []*metapb.RaftLogEntry // log[0] is sentinel {Index: snapshotLastIndex, Term: snapshotLastTerm}

	// Volatile state on all servers
	role        metapb.RaftRole
	leaderID    string
	leaderAddr  string
	commitIndex uint64
	lastApplied uint64

	// Volatile state on leaders
	nextIndex    map[string]uint64
	matchIndex   map[string]uint64
	peerLastSeen map[string]time.Time

	// Pending client proposals waiting for apply
	waiters map[uint64]waitHandle

	// Control channels & synchronization
	lastHeard time.Time
	applyCond *sync.Cond
	stopCh    chan struct{}
	stopped   bool
	wg        sync.WaitGroup

	// Optional callback invoked whenever leadership status changes
	onLeaderChange func(isLeader bool, term uint64)
}

// NewNode initializes a Raft node and restores persisted WAL/snapshot if present.
func NewNode(cfg Config, sm StateMachine, transport PeerTransport, onLeaderChange func(bool, uint64)) (*Node, error) {
	if cfg.ElectionTimeoutMin <= 0 {
		cfg.ElectionTimeoutMin = 300 * time.Millisecond
	}
	if cfg.ElectionTimeoutMax <= cfg.ElectionTimeoutMin {
		cfg.ElectionTimeoutMax = cfg.ElectionTimeoutMin * 2
	}
	if cfg.HeartbeatInterval <= 0 {
		cfg.HeartbeatInterval = 100 * time.Millisecond
	}
	if cfg.RPCTimeout <= 0 {
		cfg.RPCTimeout = 800 * time.Millisecond
	}
	if cfg.SnapshotThreshold <= 0 {
		cfg.SnapshotThreshold = 500
	}

	st, err := NewStorage(cfg.DataDir)
	if err != nil {
		return nil, err
	}

	term, votedFor, snapIdx, snapTerm, entries, err := st.LoadState()
	if err != nil {
		return nil, err
	}
	snapData, err := st.LoadSnapshot()
	if err != nil {
		return nil, err
	}
	if len(snapData) > 0 {
		if err := sm.Restore(snapData); err != nil {
			return nil, fmt.Errorf("restore state machine snapshot: %w", err)
		}
	}

	peers := make(map[string]string, len(cfg.Peers))
	for id, addr := range cfg.Peers {
		if id != cfg.NodeID {
			peers[id] = addr
		}
	}

	seed := time.Now().UnixNano()
	for _, ch := range cfg.NodeID {
		seed = seed*31 + int64(ch)
	}

	n := &Node{
		cfg:               cfg,
		peerAddrs:         peers,
		storage:           st,
		sm:                sm,
		transport:         transport,
		rng:               rand.New(rand.NewSource(seed)),
		currentTerm:       term,
		votedFor:          votedFor,
		snapshotLastIndex: snapIdx,
		snapshotLastTerm:  snapTerm,
		log:               entries,
		role:              metapb.RaftRole_RAFT_FOLLOWER,
		commitIndex:       snapIdx,
		lastApplied:       snapIdx,
		nextIndex:         make(map[string]uint64),
		matchIndex:        make(map[string]uint64),
		peerLastSeen:      make(map[string]time.Time),
		waiters:           make(map[uint64]waitHandle),
		lastHeard:         time.Now(),
		stopCh:            make(chan struct{}),
		onLeaderChange:    onLeaderChange,
	}
	n.applyCond = sync.NewCond(&n.mu)
	return n, nil
}

// Start launches the election timer and state-machine applier goroutines.
func (n *Node) Start() {
	n.wg.Add(2)
	go n.electionLoop()
	go n.applyLoop()
}

// Stop gracefully halts all Raft background goroutines.
func (n *Node) Stop() {
	n.mu.Lock()
	if n.stopped {
		n.mu.Unlock()
		return
	}
	n.stopped = true
	close(n.stopCh)
	n.failAllWaitersLocked(ErrStopped)
	n.applyCond.Broadcast()
	n.mu.Unlock()

	n.wg.Wait()
}

// Propose appends a command to the Leader's Raft log and blocks until committed and applied.
func (n *Node) Propose(ctx context.Context, command []byte) ([]byte, error) {
	n.mu.Lock()
	if n.stopped {
		n.mu.Unlock()
		return nil, ErrStopped
	}
	if n.role != metapb.RaftRole_RAFT_LEADER {
		n.mu.Unlock()
		return nil, ErrNotLeader
	}

	idx := n.lastLogIndexLocked() + 1
	term := n.currentTerm
	entry := &metapb.RaftLogEntry{
		Index:   idx,
		Term:    term,
		Command: append([]byte(nil), command...),
	}
	n.log = append(n.log, entry)
	if err := n.persistLocked(); err != nil {
		// Roll back in-memory append on disk failure
		n.log = n.log[:len(n.log)-1]
		n.mu.Unlock()
		return nil, err
	}

	ch := make(chan ApplyResult, 1)
	n.waiters[idx] = waitHandle{term: term, ch: ch}

	// Single-node cluster fast path
	if len(n.peerAddrs) == 0 {
		n.commitIndex = idx
		n.applyCond.Signal()
	} else {
		// Trigger immediate replication instead of waiting for next heartbeat tick
		go n.broadcastAppendEntries(term)
	}
	n.mu.Unlock()

	select {
	case res := <-ch:
		return res.Data, res.Err
	case <-ctx.Done():
		n.mu.Lock()
		delete(n.waiters, idx)
		n.mu.Unlock()
		return nil, ctx.Err()
	case <-n.stopCh:
		return nil, ErrStopped
	}
}

// Status returns current Raft telemetry for GetRaftStatus and /health.
func (n *Node) Status() Status {
	n.mu.Lock()
	defer n.mu.Unlock()

	alive := int32(1) // self
	cutoff := time.Now().Add(-3 * n.cfg.ElectionTimeoutMax)
	if n.role == metapb.RaftRole_RAFT_LEADER {
		for _, ts := range n.peerLastSeen {
			if ts.After(cutoff) {
				alive++
			}
		}
	} else if n.leaderID != "" && time.Since(n.lastHeard) < n.cfg.ElectionTimeoutMax*2 {
		// Follower knows at least self + leader are alive
		alive = int32(len(n.peerAddrs) + 1)
		if alive > 2 {
			alive = 2
		}
	}

	return Status{
		NodeID:      n.cfg.NodeID,
		Role:        n.role,
		Term:        n.currentTerm,
		LeaderID:    n.leaderID,
		LeaderAddr:  n.leaderAddr,
		CommitIndex: n.commitIndex,
		LastApplied: n.lastApplied,
		LogLength:   n.lastLogIndexLocked(),
		PeersAlive:  alive,
	}
}

// IsLeader returns true if this node is currently the Raft Leader.
func (n *Node) IsLeader() (bool, uint64, string, string) {
	n.mu.Lock()
	defer n.mu.Unlock()
	return n.role == metapb.RaftRole_RAFT_LEADER, n.currentTerm, n.leaderID, n.leaderAddr
}

// ==================== Incoming Raft RPC Handlers ====================

// HandleRequestVote implements Raft §5.2 & §5.4.1 leader election voting rules.
func (n *Node) HandleRequestVote(req *metapb.RequestVoteRequest) *metapb.RequestVoteResponse {
	n.mu.Lock()
	defer n.mu.Unlock()

	resp := &metapb.RequestVoteResponse{
		Term:        n.currentTerm,
		VoteGranted: false,
	}

	if req.Term < n.currentTerm {
		return resp
	}

	if req.Term > n.currentTerm {
		n.becomeFollowerLocked(req.Term, "", "")
		resp.Term = n.currentTerm
	}

	myLastIdx := n.lastLogIndexLocked()
	myLastTerm := n.lastLogTermLocked()
	upToDate := req.LastLogTerm > myLastTerm ||
		(req.LastLogTerm == myLastTerm && req.LastLogIndex >= myLastIdx)

	if (n.votedFor == "" || n.votedFor == req.CandidateId) && upToDate {
		n.votedFor = req.CandidateId
		n.lastHeard = time.Now()
		if err := n.persistLocked(); err != nil {
			log.Printf("[%s] ERROR persist vote: %v", n.cfg.NodeID, err)
			return resp
		}
		resp.VoteGranted = true
	}

	resp.Term = n.currentTerm
	return resp
}

// HandleAppendEntries implements Raft §5.3 log replication, heartbeat reset, and fast conflict backup.
func (n *Node) HandleAppendEntries(req *metapb.AppendEntriesRequest) *metapb.AppendEntriesResponse {
	n.mu.Lock()
	defer n.mu.Unlock()

	resp := &metapb.AppendEntriesResponse{
		Term:    n.currentTerm,
		Success: false,
	}

	if req.Term < n.currentTerm {
		return resp
	}

	if req.Term > n.currentTerm || n.role != metapb.RaftRole_RAFT_FOLLOWER {
		n.becomeFollowerLocked(req.Term, req.LeaderId, req.LeaderAddr)
	} else {
		n.leaderID = req.LeaderId
		n.leaderAddr = req.LeaderAddr
	}
	n.lastHeard = time.Now()
	resp.Term = n.currentTerm

	// Handle RPC whose PrevLogIndex is behind our snapshot (delayed/duplicate RPC)
	entries := req.Entries
	prevIdx := req.PrevLogIndex
	prevTerm := req.PrevLogTerm

	if prevIdx < n.snapshotLastIndex {
		overlap := n.snapshotLastIndex - prevIdx
		if overlap >= uint64(len(entries)) {
			// Entire batch already covered by snapshot
			resp.Success = true
			return resp
		}
		entries = entries[overlap:]
		prevIdx = n.snapshotLastIndex
		prevTerm = n.snapshotLastTerm
	}

	lastIdx := n.lastLogIndexLocked()
	if prevIdx > lastIdx {
		resp.ConflictIndex = lastIdx + 1
		resp.ConflictTerm = 0
		return resp
	}

	if n.termAtLocked(prevIdx) != prevTerm {
		conflictTerm := n.termAtLocked(prevIdx)
		conflictIdx := prevIdx
		for conflictIdx > n.snapshotLastIndex+1 && n.termAtLocked(conflictIdx-1) == conflictTerm {
			conflictIdx--
		}
		resp.ConflictTerm = conflictTerm
		resp.ConflictIndex = conflictIdx
		return resp
	}

	// Merge entries: ONLY truncate on an actual term mismatch (never clobber valid newer entries)
	modified := false
	for i, e := range entries {
		targetIdx := prevIdx + 1 + uint64(i)
		if targetIdx <= n.lastLogIndexLocked() {
			if n.termAtLocked(targetIdx) != e.Term {
				slicePos := targetIdx - n.snapshotLastIndex
				n.log = n.log[:slicePos]
				n.log = append(n.log, cloneEntry(e))
				modified = true
			}
		} else {
			n.log = append(n.log, cloneEntry(e))
			modified = true
		}
	}

	if modified {
		if err := n.persistLocked(); err != nil {
			log.Printf("[%s] ERROR persist append entries: %v", n.cfg.NodeID, err)
			return resp
		}
	}

	if req.LeaderCommit > n.commitIndex {
		newCommit := req.LeaderCommit
		if l := n.lastLogIndexLocked(); l < newCommit {
			newCommit = l
		}
		if newCommit > n.commitIndex {
			n.commitIndex = newCommit
			n.applyCond.Signal()
		}
	}

	resp.Success = true
	return resp
}

// HandleInstallSnapshot installs a Leader's snapshot when a Follower lags behind compaction.
func (n *Node) HandleInstallSnapshot(req *metapb.InstallSnapshotRequest) *metapb.InstallSnapshotResponse {
	n.applyMu.Lock()
	defer n.applyMu.Unlock()

	n.mu.Lock()
	defer n.mu.Unlock()

	resp := &metapb.InstallSnapshotResponse{Term: n.currentTerm}
	if req.Term < n.currentTerm {
		return resp
	}
	leaderAddr := n.peerAddrs[req.LeaderId]
	if req.Term > n.currentTerm || n.role != metapb.RaftRole_RAFT_FOLLOWER {
		n.becomeFollowerLocked(req.Term, req.LeaderId, leaderAddr)
	} else if req.LeaderId != "" {
		n.leaderID = req.LeaderId
		if leaderAddr != "" {
			n.leaderAddr = leaderAddr
		}
	}
	n.lastHeard = time.Now()
	resp.Term = n.currentTerm

	if req.LastIncludedIndex <= n.snapshotLastIndex || req.LastIncludedIndex <= n.commitIndex {
		return resp
	}

	if err := n.sm.Restore(req.Data); err != nil {
		log.Printf("[%s] ERROR restore snapshot: %v", n.cfg.NodeID, err)
		return resp
	}
	if err := n.storage.SaveSnapshot(req.Data); err != nil {
		log.Printf("[%s] ERROR save snapshot: %v", n.cfg.NodeID, err)
		return resp
	}

	// Retain suffix if log already contains LastIncludedIndex with matching term
	if req.LastIncludedIndex <= n.lastLogIndexLocked() && n.termAtLocked(req.LastIncludedIndex) == req.LastIncludedTerm {
		cut := req.LastIncludedIndex - n.snapshotLastIndex
		suffix := append([]*metapb.RaftLogEntry{{Index: req.LastIncludedIndex, Term: req.LastIncludedTerm}}, n.log[cut+1:]...)
		n.log = suffix
	} else {
		n.log = []*metapb.RaftLogEntry{{Index: req.LastIncludedIndex, Term: req.LastIncludedTerm}}
	}

	n.snapshotLastIndex = req.LastIncludedIndex
	n.snapshotLastTerm = req.LastIncludedTerm
	n.commitIndex = req.LastIncludedIndex
	n.lastApplied = req.LastIncludedIndex
	if err := n.persistLocked(); err != nil {
		log.Printf("[%s] ERROR persist post-snapshot state: %v", n.cfg.NodeID, err)
	}
	return resp
}

// ==================== Internal Loops ====================

func (n *Node) electionLoop() {
	defer n.wg.Done()
	for {
		timeout := n.randomElectionTimeout()
		timer := time.NewTimer(timeout)
		select {
		case <-n.stopCh:
			timer.Stop()
			return
		case <-timer.C:
		}

		n.mu.Lock()
		if n.stopped {
			n.mu.Unlock()
			return
		}
		if n.role != metapb.RaftRole_RAFT_LEADER && time.Since(n.lastHeard) >= timeout {
			n.startElectionLocked()
		}
		n.mu.Unlock()
	}
}

func (n *Node) startElectionLocked() {
	n.role = metapb.RaftRole_RAFT_CANDIDATE
	n.currentTerm++
	n.votedFor = n.cfg.NodeID
	n.leaderID = ""
	n.leaderAddr = ""
	n.lastHeard = time.Now()
	if err := n.persistLocked(); err != nil {
		log.Printf("[%s] ERROR persist election start: %v", n.cfg.NodeID, err)
	}

	term := n.currentTerm
	lastIdx := n.lastLogIndexLocked()
	lastTerm := n.lastLogTermLocked()
	totalNodes := len(n.peerAddrs) + 1
	majority := totalNodes/2 + 1

	log.Printf("[%s] starting election for term %d (lastIdx=%d, lastTerm=%d)", n.cfg.NodeID, term, lastIdx, lastTerm)

	// Single-node edge case
	if totalNodes == 1 {
		n.becomeLeaderLocked()
		return
	}

	votes := 1
	var voteMu sync.Mutex

	for peerID, peerAddr := range n.peerAddrs {
		pid, addr := peerID, peerAddr
		go func() {
			ctx, cancel := context.WithTimeout(context.Background(), n.cfg.RPCTimeout)
			defer cancel()

			req := &metapb.RequestVoteRequest{
				Term:         term,
				CandidateId:  n.cfg.NodeID,
				LastLogIndex: lastIdx,
				LastLogTerm:  lastTerm,
			}
			resp, err := n.transport.SendRequestVote(ctx, addr, req)
			if err != nil {
				return
			}

			n.mu.Lock()
			defer n.mu.Unlock()
			if n.stopped {
				return
			}
			if resp.Term > n.currentTerm {
				n.becomeFollowerLocked(resp.Term, "", "")
				return
			}
			if n.role != metapb.RaftRole_RAFT_CANDIDATE || n.currentTerm != term {
				return
			}
			if resp.VoteGranted {
				n.peerLastSeen[pid] = time.Now()
				voteMu.Lock()
				votes++
				won := votes == majority
				voteMu.Unlock()
				if won {
					n.becomeLeaderLocked()
				}
			}
		}()
	}
}

func (n *Node) becomeLeaderLocked() {
	n.role = metapb.RaftRole_RAFT_LEADER
	n.leaderID = n.cfg.NodeID
	n.leaderAddr = n.cfg.AdvertiseAddr
	term := n.currentTerm

	// Append a no-op entry in currentTerm so entries from previous terms commit promptly (Raft §8)
	noopIdx := n.lastLogIndexLocked() + 1
	n.log = append(n.log, &metapb.RaftLogEntry{
		Index:   noopIdx,
		Term:    term,
		Command: nil,
	})
	if err := n.persistLocked(); err != nil {
		log.Printf("[%s] ERROR persist leader noop: %v", n.cfg.NodeID, err)
	}

	next := noopIdx
	for pid := range n.peerAddrs {
		n.nextIndex[pid] = next
		n.matchIndex[pid] = 0
		n.peerLastSeen[pid] = time.Now()
	}

	if len(n.peerAddrs) == 0 {
		n.commitIndex = noopIdx
		n.applyCond.Signal()
	}

	log.Printf("[%s] BECAME LEADER at term %d (logLen=%d)", n.cfg.NodeID, term, n.lastLogIndexLocked())

	if n.onLeaderChange != nil {
		go n.onLeaderChange(true, term)
	}

	n.wg.Add(1)
	go n.heartbeatLoop(term)
}

func (n *Node) becomeFollowerLocked(newTerm uint64, leaderID, leaderAddr string) {
	wasLeader := n.role == metapb.RaftRole_RAFT_LEADER
	termChanged := newTerm != n.currentTerm

	n.role = metapb.RaftRole_RAFT_FOLLOWER
	n.currentTerm = newTerm
	if termChanged {
		n.votedFor = ""
	}
	if leaderID != "" {
		n.leaderID = leaderID
		n.leaderAddr = leaderAddr
	}
	if wasLeader {
		n.failAllWaitersLocked(ErrApplyFailed)
		if n.onLeaderChange != nil {
			go n.onLeaderChange(false, newTerm)
		}
	}
	if termChanged {
		if err := n.persistLocked(); err != nil {
			log.Printf("[%s] ERROR persist follower transition: %v", n.cfg.NodeID, err)
		}
	}
}

func (n *Node) heartbeatLoop(term uint64) {
	defer n.wg.Done()
	// Send initial heartbeat immediately upon election
	n.broadcastAppendEntries(term)

	ticker := time.NewTicker(n.cfg.HeartbeatInterval)
	defer ticker.Stop()

	for {
		select {
		case <-n.stopCh:
			return
		case <-ticker.C:
			n.mu.Lock()
			stillLeader := !n.stopped && n.role == metapb.RaftRole_RAFT_LEADER && n.currentTerm == term
			n.mu.Unlock()
			if !stillLeader {
				return
			}
			n.broadcastAppendEntries(term)
		}
	}
}

func (n *Node) broadcastAppendEntries(term uint64) {
	n.mu.Lock()
	if n.stopped || n.role != metapb.RaftRole_RAFT_LEADER || n.currentTerm != term {
		n.mu.Unlock()
		return
	}
	peers := make(map[string]string, len(n.peerAddrs))
	for k, v := range n.peerAddrs {
		peers[k] = v
	}
	n.mu.Unlock()

	for pid, addr := range peers {
		go n.replicateToPeer(term, pid, addr)
	}
}

func (n *Node) replicateToPeer(term uint64, peerID, peerAddr string) {
	n.mu.Lock()
	if n.stopped || n.role != metapb.RaftRole_RAFT_LEADER || n.currentTerm != term {
		n.mu.Unlock()
		return
	}

	nextIdx := n.nextIndex[peerID]
	if nextIdx <= n.snapshotLastIndex {
		// Follower is behind our compacted snapshot: ship snapshot via InstallSnapshot
		snapIdx := n.snapshotLastIndex
		snapTerm := n.snapshotLastTerm
		snapData, err := n.storage.LoadSnapshot()
		n.mu.Unlock()
		if err != nil || len(snapData) == 0 {
			return
		}

		ctx, cancel := context.WithTimeout(context.Background(), n.cfg.RPCTimeout*2)
		defer cancel()
		resp, err := n.transport.SendInstallSnapshot(ctx, peerAddr, &metapb.InstallSnapshotRequest{
			Term:              term,
			LeaderId:          n.cfg.NodeID,
			LastIncludedIndex: snapIdx,
			LastIncludedTerm:  snapTerm,
			Data:              snapData,
		})
		if err != nil {
			return
		}

		n.mu.Lock()
		defer n.mu.Unlock()
		if resp.Term > n.currentTerm {
			n.becomeFollowerLocked(resp.Term, "", "")
			return
		}
		if n.role == metapb.RaftRole_RAFT_LEADER && n.currentTerm == term {
			n.peerLastSeen[peerID] = time.Now()
			if snapIdx > n.matchIndex[peerID] {
				n.matchIndex[peerID] = snapIdx
			}
			if snapIdx+1 > n.nextIndex[peerID] {
				n.nextIndex[peerID] = snapIdx + 1
			}
		}
		return
	}

	prevIdx := nextIdx - 1
	prevTerm := n.termAtLocked(prevIdx)
	sliceStart := nextIdx - n.snapshotLastIndex
	var entries []*metapb.RaftLogEntry
	if int(sliceStart) < len(n.log) {
		entries = make([]*metapb.RaftLogEntry, len(n.log)-int(sliceStart))
		for i, e := range n.log[sliceStart:] {
			entries[i] = cloneEntry(e)
		}
	}
	leaderCommit := n.commitIndex
	n.mu.Unlock()

	ctx, cancel := context.WithTimeout(context.Background(), n.cfg.RPCTimeout)
	defer cancel()

	resp, err := n.transport.SendAppendEntries(ctx, peerAddr, &metapb.AppendEntriesRequest{
		Term:         term,
		LeaderId:     n.cfg.NodeID,
		LeaderAddr:   n.cfg.AdvertiseAddr,
		PrevLogIndex: prevIdx,
		PrevLogTerm:  prevTerm,
		Entries:      entries,
		LeaderCommit: leaderCommit,
	})
	if err != nil {
		return
	}

	n.mu.Lock()
	defer n.mu.Unlock()
	if n.stopped {
		return
	}
	if resp.Term > n.currentTerm {
		n.becomeFollowerLocked(resp.Term, "", "")
		return
	}
	if n.role != metapb.RaftRole_RAFT_LEADER || n.currentTerm != term {
		return
	}

	n.peerLastSeen[peerID] = time.Now()

	if resp.Success {
		newMatch := prevIdx + uint64(len(entries))
		if newMatch > n.matchIndex[peerID] {
			n.matchIndex[peerID] = newMatch
			n.nextIndex[peerID] = newMatch + 1
		}
		n.advanceCommitIndexLocked()
	} else {
		// Fast conflict backup
		if resp.ConflictTerm > 0 {
			found := uint64(0)
			for idx := n.lastLogIndexLocked(); idx > n.snapshotLastIndex; idx-- {
				if n.termAtLocked(idx) == resp.ConflictTerm {
					found = idx
					break
				}
			}
			if found > 0 {
				n.nextIndex[peerID] = found + 1
			} else {
				n.nextIndex[peerID] = resp.ConflictIndex
			}
		} else if resp.ConflictIndex > 0 {
			n.nextIndex[peerID] = resp.ConflictIndex
		} else if n.nextIndex[peerID] > 1 {
			n.nextIndex[peerID]--
		}
		if n.nextIndex[peerID] < 1 {
			n.nextIndex[peerID] = 1
		}
	}
}

func (n *Node) advanceCommitIndexLocked() {
	total := len(n.peerAddrs) + 1
	majority := total/2 + 1
	lastIdx := n.lastLogIndexLocked()

	for idx := lastIdx; idx > n.commitIndex; idx-- {
		// Raft §5.4.2: Leader only commits entries from its own currentTerm
		if n.termAtLocked(idx) != n.currentTerm {
			continue
		}
		replicated := 1 // self
		for pid := range n.peerAddrs {
			if n.matchIndex[pid] >= idx {
				replicated++
			}
		}
		if replicated >= majority {
			n.commitIndex = idx
			n.applyCond.Signal()
			break
		}
	}
}

func (n *Node) applyLoop() {
	defer n.wg.Done()
	for {
		n.mu.Lock()
		for !n.stopped && n.lastApplied >= n.commitIndex {
			n.applyCond.Wait()
		}
		if n.stopped {
			n.mu.Unlock()
			return
		}
		n.mu.Unlock()

		// Acquire applyMu before mu so HandleInstallSnapshot can never interleave with Apply
		n.applyMu.Lock()
		n.mu.Lock()
		var batch []*metapb.RaftLogEntry
		for n.lastApplied < n.commitIndex {
			nextIdx := n.lastApplied + 1
			if nextIdx <= n.snapshotLastIndex {
				n.lastApplied = n.snapshotLastIndex
				continue
			}
			batch = append(batch, cloneEntry(n.log[nextIdx-n.snapshotLastIndex]))
			n.lastApplied = nextIdx
		}
		n.mu.Unlock()

		for _, entry := range batch {
			var (
				resData []byte
				resErr  error
			)
			// Skip leader no-op entries (empty command)
			if len(entry.Command) > 0 {
				resData, resErr = n.sm.Apply(entry.Command)
			}

			n.mu.Lock()
			if wh, ok := n.waiters[entry.Index]; ok {
				delete(n.waiters, entry.Index)
				if wh.term == entry.Term {
					wh.ch <- ApplyResult{Data: resData, Err: resErr}
				} else {
					wh.ch <- ApplyResult{Err: ErrApplyFailed}
				}
			}
			needSnapshot := len(n.log) > n.cfg.SnapshotThreshold
			snapIdx := n.lastApplied
			n.mu.Unlock()

			if needSnapshot {
				n.tryCompactLog(snapIdx)
			}
		}
		n.applyMu.Unlock()
	}
}

func (n *Node) tryCompactLog(upToIndex uint64) {
	snapData, err := n.sm.Snapshot()
	if err != nil {
		log.Printf("[%s] ERROR take snapshot: %v", n.cfg.NodeID, err)
		return
	}

	n.mu.Lock()
	defer n.mu.Unlock()
	if upToIndex <= n.snapshotLastIndex || upToIndex > n.lastLogIndexLocked() {
		return
	}
	snapTerm := n.termAtLocked(upToIndex)
	if err := n.storage.SaveSnapshot(snapData); err != nil {
		log.Printf("[%s] ERROR save snapshot: %v", n.cfg.NodeID, err)
		return
	}

	cut := upToIndex - n.snapshotLastIndex
	newLog := make([]*metapb.RaftLogEntry, 0, len(n.log)-int(cut))
	newLog = append(newLog, &metapb.RaftLogEntry{Index: upToIndex, Term: snapTerm})
	newLog = append(newLog, n.log[cut+1:]...)

	n.snapshotLastIndex = upToIndex
	n.snapshotLastTerm = snapTerm
	n.log = newLog
	if err := n.persistLocked(); err != nil {
		log.Printf("[%s] ERROR persist compacted log: %v", n.cfg.NodeID, err)
	}
}

// ==================== Helpers (caller holds n.mu) ====================

func (n *Node) lastLogIndexLocked() uint64 {
	return n.snapshotLastIndex + uint64(len(n.log)-1)
}

func (n *Node) lastLogTermLocked() uint64 {
	return n.log[len(n.log)-1].Term
}

func (n *Node) termAtLocked(index uint64) uint64 {
	if index == n.snapshotLastIndex {
		return n.snapshotLastTerm
	}
	if index < n.snapshotLastIndex || index > n.lastLogIndexLocked() {
		return 0
	}
	return n.log[index-n.snapshotLastIndex].Term
}

func (n *Node) persistLocked() error {
	return n.storage.SaveState(n.currentTerm, n.votedFor, n.snapshotLastIndex, n.snapshotLastTerm, n.log)
}

func (n *Node) failAllWaitersLocked(err error) {
	for idx, wh := range n.waiters {
		wh.ch <- ApplyResult{Err: err}
		delete(n.waiters, idx)
	}
}

func (n *Node) randomElectionTimeout() time.Duration {
	n.mu.Lock()
	defer n.mu.Unlock()
	span := int64(n.cfg.ElectionTimeoutMax - n.cfg.ElectionTimeoutMin)
	if span <= 0 {
		return n.cfg.ElectionTimeoutMin
	}
	return n.cfg.ElectionTimeoutMin + time.Duration(n.rng.Int63n(span))
}

func cloneEntry(e *metapb.RaftLogEntry) *metapb.RaftLogEntry {
	var cmd []byte
	if len(e.Command) > 0 {
		cmd = append([]byte(nil), e.Command...)
	}
	return &metapb.RaftLogEntry{
		Index:   e.Index,
		Term:    e.Term,
		Command: cmd,
	}
}

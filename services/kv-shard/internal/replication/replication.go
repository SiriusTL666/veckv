package replication

import (
	"context"
	"fmt"
	"log/slog"
	"sync"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"

	"veckv/gen/go/kvpb"
	"veckv/gen/go/metapb"
	"veckv/services/kv-shard/internal/config"
	"veckv/services/kv-shard/internal/storage"
)

const (
	asyncQueueSize     = 1024
	asyncBatchLimit    = 64
	asyncFlushInterval = 20 * time.Millisecond
	catchUpRetryDelay  = 500 * time.Millisecond
)

// Manager handles primary-replica WAL replication (SYNC/ASYNC) and restart catch-up.
type Manager struct {
	nodeID     string
	store      *storage.Store
	rpcTimeout time.Duration

	mu         sync.RWMutex
	role       string
	mode       kvpb.ReplicationMode
	peerAddr   string
	peerConn   *grpc.ClientConn
	peerClient kvpb.KVServiceClient

	asyncCh  chan *kvpb.KVWalEntry
	stopCh   chan struct{}
	stopOnce sync.Once
	wg       sync.WaitGroup
}

// NewManager creates a replication Manager. Call Start() to enable async replication.
func NewManager(
	nodeID, role, peerAddr string,
	mode kvpb.ReplicationMode,
	rpcTimeout time.Duration,
	store *storage.Store,
) *Manager {
	if rpcTimeout <= 0 {
		rpcTimeout = config.DefaultRPCTimeout
	}
	return &Manager{
		nodeID:     nodeID,
		store:      store,
		rpcTimeout: rpcTimeout,
		role:       role,
		mode:       mode,
		peerAddr:   peerAddr,
		asyncCh:    make(chan *kvpb.KVWalEntry, asyncQueueSize),
		stopCh:     make(chan struct{}),
	}
}

// Start launches the background asynchronous replication worker.
func (m *Manager) Start() {
	m.wg.Add(1)
	go m.asyncWorker()
}

// Close stops background workers and closes any active peer gRPC connection.
func (m *Manager) Close() error {
	m.stopOnce.Do(func() {
		close(m.stopCh)
	})
	m.wg.Wait()

	m.mu.Lock()
	defer m.mu.Unlock()
	if m.peerConn != nil {
		err := m.peerConn.Close()
		m.peerConn = nil
		m.peerClient = nil
		return err
	}
	return nil
}

// Role returns the current node role ("PRIMARY" or "REPLICA").
func (m *Manager) Role() string {
	m.mu.RLock()
	defer m.mu.RUnlock()
	return m.role
}

// Mode returns the current replication mode.
func (m *Manager) Mode() kvpb.ReplicationMode {
	m.mu.RLock()
	defer m.mu.RUnlock()
	return m.mode
}

// PeerAddr returns the current peer gRPC address.
func (m *Manager) PeerAddr() string {
	m.mu.RLock()
	defer m.mu.RUnlock()
	return m.peerAddr
}

// SetConfig dynamically updates replication mode, node role, and/or peer address.
func (m *Manager) SetConfig(mode *kvpb.ReplicationMode, newRole string, newPeerAddr string) error {
	var parsedRole string
	if newRole != "" {
		r, err := config.ParseRole(newRole)
		if err != nil {
			return err
		}
		parsedRole = r
	}

	m.mu.Lock()
	defer m.mu.Unlock()

	if mode != nil {
		m.mode = *mode
	}
	if parsedRole != "" {
		if m.role != parsedRole {
			slog.Info("node role updated via SetConfig", "node_id", m.nodeID, "old_role", m.role, "new_role", parsedRole)
		}
		m.role = parsedRole
	}
	if newPeerAddr != "" && newPeerAddr != m.peerAddr {
		slog.Info("peer address updated via SetConfig", "node_id", m.nodeID, "old_peer", m.peerAddr, "new_peer", newPeerAddr)
		m.resetPeerConnLocked(newPeerAddr)
	}
	return nil
}

// UpdateFromHeartbeat applies role promotion/demotion and peer address updates returned by Meta-Raft.
func (m *Manager) UpdateFromHeartbeat(assignedRole metapb.NodeRole, peerAddr string) {
	m.mu.Lock()

	if assignedRole == metapb.NodeRole_ROLE_PRIMARY && m.role != config.RolePrimary {
		slog.Warn("promoted to PRIMARY by control plane", "node_id", m.nodeID, "old_role", m.role)
		m.role = config.RolePrimary
	} else if assignedRole == metapb.NodeRole_ROLE_REPLICA && m.role != config.RoleReplica {
		slog.Warn("demoted to REPLICA by control plane", "node_id", m.nodeID, "old_role", m.role)
		m.role = config.RoleReplica
	}
	if peerAddr != "" && peerAddr != m.peerAddr {
		slog.Info("peer address updated from heartbeat", "node_id", m.nodeID, "old_peer", m.peerAddr, "new_peer", peerAddr)
		m.resetPeerConnLocked(peerAddr)
	}
	m.mu.Unlock()
}

// Write holds the role stable through the local commit, but never across a peer RPC.
func (m *Manager) Write(ctx context.Context, mode kvpb.ReplicationMode, commit func() (*kvpb.KVWalEntry, error)) (uint64, bool, error) {
	m.mu.RLock()
	if m.role != config.RolePrimary {
		m.mu.RUnlock()
		return 0, false, fmt.Errorf("client writes require PRIMARY")
	}
	// Proto3 cannot distinguish an omitted enum from REPL_SYNC (zero).
	if mode == kvpb.ReplicationMode_REPL_SYNC {
		mode = m.mode
	}
	entry, err := commit()
	m.mu.RUnlock()
	if err != nil {
		return 0, false, err
	}
	return entry.GetSeq(), m.Replicate(ctx, entry, mode), nil
}

// ApplyReplicaEntries serializes incoming WAL commits with role changes.
func (m *Manager) ApplyReplicaEntries(entries []*kvpb.KVWalEntry) (uint64, error) {
	m.mu.RLock()
	defer m.mu.RUnlock()
	if m.role != config.RoleReplica {
		_, seq := m.store.Stats()
		return seq, fmt.Errorf("replication target must be REPLICA")
	}
	return m.store.ApplyWalEntries(entries)
}

// Replicate sends entry to the peer according to mode.
// In REPL_SYNC, it waits for peer acknowledgement and degrades gracefully (returns false) on failure.
// In REPL_ASYNC, it enqueues for background batching and returns false immediately.
func (m *Manager) Replicate(ctx context.Context, entry *kvpb.KVWalEntry, mode kvpb.ReplicationMode) bool {
	if entry == nil || m.PeerAddr() == "" {
		return false
	}

	if mode == kvpb.ReplicationMode_REPL_ASYNC {
		select {
		case m.asyncCh <- entry:
		default:
			slog.Warn("async replication queue full, dropping entry", "node_id", m.nodeID, "seq", entry.GetSeq())
		}
		return false
	}

	if err := m.sendBatch(ctx, []*kvpb.KVWalEntry{entry}); err != nil {
		slog.Warn("sync replication degraded", "node_id", m.nodeID, "seq", entry.GetSeq(), "peer", m.PeerAddr(), "err", err)
		return false
	}
	return true
}

// SyncFromPeer pulls missing WAL entries (seq > local last_seq) from peer and applies them locally.
func (m *Manager) SyncFromPeer(ctx context.Context) (uint64, error) {
	_, localSeq := m.store.Stats()
	peerAddr := m.PeerAddr()
	if peerAddr == "" || m.Role() != config.RoleReplica {
		return localSeq, nil
	}

	client, err := m.getOrDialPeer(peerAddr)
	if err != nil {
		return localSeq, err
	}

	rpcCtx, cancel := context.WithTimeout(ctx, m.rpcTimeout)
	defer cancel()

	resp, err := client.SyncFromSeq(rpcCtx, &kvpb.SyncFromSeqRequest{
		RequesterId: m.nodeID,
		FromSeq:     localSeq,
	})
	if err != nil {
		return localSeq, fmt.Errorf("SyncFromSeq from %s: %w", peerAddr, err)
	}

	if len(resp.GetEntries()) == 0 {
		return localSeq, nil
	}

	appliedSeq, err := m.ApplyReplicaEntries(resp.GetEntries())
	if err != nil {
		return appliedSeq, fmt.Errorf("apply synced entries: %w", err)
	}
	slog.Info("caught up WAL from peer", "node_id", m.nodeID, "peer", peerAddr, "from_seq", localSeq, "applied_seq", appliedSeq, "entries", len(resp.GetEntries()))
	return appliedSeq, nil
}

// StartCatchUpLoop periodically repairs missed pushes, including a lost final ASYNC batch.
func (m *Manager) StartCatchUpLoop(ctx context.Context) {
	m.wg.Add(1)
	go func() {
		defer m.wg.Done()
		for {
			if _, err := m.SyncFromPeer(ctx); err != nil {
				slog.Debug("catch-up sync pending", "node_id", m.nodeID, "peer", m.PeerAddr(), "err", err)
			}

			select {
			case <-ctx.Done():
				return
			case <-m.stopCh:
				return
			case <-time.After(catchUpRetryDelay):
			}
		}
	}()
}

func (m *Manager) asyncWorker() {
	defer m.wg.Done()

	ticker := time.NewTicker(asyncFlushInterval)
	defer ticker.Stop()

	batch := make([]*kvpb.KVWalEntry, 0, asyncBatchLimit)
	flush := func() {
		if len(batch) == 0 {
			return
		}
		if err := m.sendBatch(context.Background(), batch); err != nil {
			slog.Warn("async replication batch failed", "node_id", m.nodeID, "count", len(batch), "peer", m.PeerAddr(), "err", err)
		}
		batch = batch[:0]
	}

	for {
		select {
		case entry := <-m.asyncCh:
			batch = append(batch, entry)
			if len(batch) >= asyncBatchLimit {
				flush()
			}
		case <-ticker.C:
			flush()
		case <-m.stopCh:
			// Drain remaining queued entries best-effort before exit.
			for {
				select {
				case entry := <-m.asyncCh:
					batch = append(batch, entry)
					if len(batch) >= asyncBatchLimit {
						flush()
					}
				default:
					flush()
					return
				}
			}
		}
	}
}

func (m *Manager) sendBatch(ctx context.Context, entries []*kvpb.KVWalEntry) error {
	peerAddr := m.PeerAddr()
	if peerAddr == "" || m.Role() != config.RolePrimary || len(entries) == 0 {
		return fmt.Errorf("no active primary replication route")
	}
	client, err := m.getOrDialPeer(peerAddr)
	if err != nil {
		return err
	}

	rpcCtx, cancel := context.WithTimeout(ctx, m.rpcTimeout)
	defer cancel()

	resp, err := client.ReplicateEntries(rpcCtx, &kvpb.ReplicateEntriesRequest{
		PrimaryId: m.nodeID,
		Entries:   entries,
	})
	if err != nil {
		return err
	}
	var target uint64
	for _, e := range entries {
		target = max(target, e.GetSeq())
	}
	// A later write can arrive before an earlier batch or after an outage.
	// Replay the missing prefix under the original RPC deadline.
	if !resp.GetOk() && resp.GetAppliedSeq()+1 < target && m.Role() == config.RolePrimary {
		missing, _, err := m.store.ReadWalAfter(resp.GetAppliedSeq())
		if err != nil {
			return err
		}
		for len(missing) > 0 && resp.GetAppliedSeq() < target {
			n := min(len(missing), asyncBatchLimit)
			resp, err = client.ReplicateEntries(rpcCtx, &kvpb.ReplicateEntriesRequest{
				PrimaryId: m.nodeID, Entries: missing[:n],
			})
			if err != nil {
				return err
			}
			if !resp.GetOk() {
				break
			}
			missing = missing[n:]
		}
	}
	if !resp.GetOk() || resp.GetAppliedSeq() < target {
		return fmt.Errorf("peer applied through %d, need %d: %s", resp.GetAppliedSeq(), target, resp.GetError())
	}
	return nil
}

func (m *Manager) getOrDialPeer(addr string) (kvpb.KVServiceClient, error) {
	m.mu.RLock()
	if m.peerClient != nil && m.peerAddr == addr {
		c := m.peerClient
		m.mu.RUnlock()
		return c, nil
	}
	m.mu.RUnlock()

	m.mu.Lock()
	defer m.mu.Unlock()
	if m.peerClient != nil && m.peerAddr == addr {
		return m.peerClient, nil
	}

	if m.peerAddr != addr {
		return nil, fmt.Errorf("peer changed while dialing %s", addr)
	}
	conn, err := grpc.NewClient(addr, grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		return nil, fmt.Errorf("dial peer %s: %w", addr, err)
	}
	if m.peerConn != nil {
		_ = m.peerConn.Close()
	}
	m.peerAddr = addr
	m.peerConn = conn
	m.peerClient = kvpb.NewKVServiceClient(conn)
	return m.peerClient, nil
}

func (m *Manager) resetPeerConnLocked(newAddr string) {
	if m.peerConn != nil {
		_ = m.peerConn.Close()
		m.peerConn = nil
		m.peerClient = nil
	}
	m.peerAddr = newAddr
}

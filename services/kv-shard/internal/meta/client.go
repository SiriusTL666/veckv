package meta

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"sync"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"

	"veckv/gen/go/metapb"
	"veckv/services/kv-shard/internal/config"
)

// StateProvider exposes node stats/role and receives control-plane role/peer updates.
type StateProvider interface {
	Stats() (docCount uint64, lastSeq uint64)
	Role() string
	UpdateFromHeartbeat(assignedRole metapb.NodeRole, peerAddr string)
}

// Client manages node registration and periodic lease heartbeats with Meta-Raft.
type Client struct {
	cfg   config.Config
	state StateProvider

	mu         sync.Mutex
	leaderAddr string
	leaseID    string
	conns      map[string]*grpc.ClientConn

	stopCh   chan struct{}
	stopOnce sync.Once
	wg       sync.WaitGroup
}

// NewClient constructs a Meta-Raft client with safe defaults.
func NewClient(cfg config.Config, state StateProvider) *Client {
	if cfg.RPCTimeout <= 0 {
		cfg.RPCTimeout = config.DefaultRPCTimeout
	}
	if cfg.HeartbeatInterval <= 0 {
		cfg.HeartbeatInterval = config.DefaultHeartbeatInterval
	}
	if cfg.LeaseTTLSec <= 0 {
		cfg.LeaseTTLSec = config.DefaultLeaseTTLSec
	}
	return &Client{
		cfg:    cfg,
		state:  state,
		conns:  make(map[string]*grpc.ClientConn),
		stopCh: make(chan struct{}),
	}
}

// Start begins background registration and periodic heartbeats.
func (c *Client) Start(ctx context.Context) {
	if len(c.cfg.MetaAddrs) == 0 {
		slog.Info("META_ADDRS not configured, skipping Meta-Raft registration", "node_id", c.cfg.NodeID)
		return
	}

	c.wg.Add(1)
	go func() {
		defer c.wg.Done()

		if err := c.HeartbeatOnce(ctx); err != nil {
			slog.Warn("initial meta registration/heartbeat failed, will retry", "node_id", c.cfg.NodeID, "err", err)
		}

		ticker := time.NewTicker(c.cfg.HeartbeatInterval)
		defer ticker.Stop()

		for {
			select {
			case <-ctx.Done():
				return
			case <-c.stopCh:
				return
			case <-ticker.C:
				if err := c.HeartbeatOnce(ctx); err != nil {
					slog.Warn("meta heartbeat failed, will retry", "node_id", c.cfg.NodeID, "err", err)
				}
			}
		}
	}()
}

// Close stops the heartbeat loop and closes all cached Meta gRPC connections.
func (c *Client) Close() error {
	c.stopOnce.Do(func() {
		close(c.stopCh)
	})
	c.wg.Wait()

	c.mu.Lock()
	defer c.mu.Unlock()
	var errs []error
	for addr, conn := range c.conns {
		if err := conn.Close(); err != nil {
			errs = append(errs, fmt.Errorf("close meta conn %s: %w", addr, err))
		}
		delete(c.conns, addr)
	}
	return errors.Join(errs...)
}

// RegisterOnce attempts to register this KV node with the Meta-Raft leader.
func (c *Client) RegisterOnce(ctx context.Context) error {
	docCount, lastSeq := c.state.Stats()
	req := &metapb.RegisterNodeRequest{
		Node: &metapb.NodeInfo{
			NodeId:      c.cfg.NodeID,
			ServiceType: metapb.ServiceType_SERVICE_KV,
			ShardId:     c.cfg.ShardID,
			Role:        toMetaRole(c.state.Role()),
			GrpcAddr:    c.cfg.AdvertiseAddr,
			HttpAddr:    c.cfg.AdvertiseHTTPAddr,
			Alive:       true,
			LastSeq:     lastSeq,
			ItemCount:   docCount,
		},
		TtlSec: c.cfg.LeaseTTLSec,
	}

	var lastErr error
	for _, addr := range c.candidates() {
		resp, err := c.callRegister(ctx, addr, req)
		if err != nil {
			lastErr = err
			continue
		}
		if !resp.GetOk() && resp.GetLeaderAddr() != "" && resp.GetLeaderAddr() != addr {
			redirectAddr := resp.GetLeaderAddr()
			resp2, err2 := c.callRegister(ctx, redirectAddr, req)
			if err2 == nil && resp2.GetOk() {
				c.setSession(redirectAddr, resp2.GetLeaseId())
				slog.Info("registered with meta leader after redirect", "node_id", c.cfg.NodeID, "leader", redirectAddr, "lease_id", resp2.GetLeaseId())
				return nil
			}
			if err2 != nil {
				lastErr = err2
			} else {
				lastErr = fmt.Errorf("meta %s rejected register: %s", redirectAddr, resp2.GetError())
			}
			continue
		}
		if !resp.GetOk() {
			lastErr = fmt.Errorf("meta %s rejected register: %s", addr, resp.GetError())
			continue
		}

		leader := addr
		if resp.GetLeaderAddr() != "" {
			leader = resp.GetLeaderAddr()
		}
		c.setSession(leader, resp.GetLeaseId())
		slog.Info("registered with meta-raft", "node_id", c.cfg.NodeID, "leader", leader, "lease_id", resp.GetLeaseId())
		return nil
	}

	if lastErr == nil {
		return errors.New("no meta addresses available")
	}
	return lastErr
}

// HeartbeatOnce sends a lease heartbeat to Meta-Raft, re-registering if needed.
func (c *Client) HeartbeatOnce(ctx context.Context) error {
	c.mu.Lock()
	leaseID := c.leaseID
	c.mu.Unlock()

	if leaseID == "" {
		if err := c.RegisterOnce(ctx); err != nil {
			return err
		}
		// Only the heartbeat response supplies the assigned role and peer.
		c.mu.Lock()
		leaseID = c.leaseID
		c.mu.Unlock()
	}

	docCount, lastSeq := c.state.Stats()
	req := &metapb.HeartbeatRequest{
		NodeId:    c.cfg.NodeID,
		LeaseId:   leaseID,
		LastSeq:   lastSeq,
		ItemCount: docCount,
	}

	var lastErr error
	for _, addr := range c.candidates() {
		resp, err := c.callHeartbeat(ctx, addr, req)
		if err != nil {
			lastErr = err
			continue
		}
		if !resp.GetOk() && resp.GetLeaderAddr() != "" && resp.GetLeaderAddr() != addr {
			redirectAddr := resp.GetLeaderAddr()
			resp2, err2 := c.callHeartbeat(ctx, redirectAddr, req)
			if err2 == nil && resp2.GetOk() {
				c.setSession(redirectAddr, leaseID)
				c.state.UpdateFromHeartbeat(resp2.GetAssignedRole(), resp2.GetPeerAddr())
				return nil
			}
			if err2 == nil && !resp2.GetOk() {
				c.clearLease()
				return fmt.Errorf("meta %s rejected heartbeat: %s", redirectAddr, resp2.GetError())
			}
			if err2 != nil {
				lastErr = err2
			}
			continue
		}
		if !resp.GetOk() {
			c.clearLease()
			return fmt.Errorf("meta %s rejected heartbeat: %s", addr, resp.GetError())
		}

		if resp.GetLeaderAddr() != "" {
			c.setSession(resp.GetLeaderAddr(), leaseID)
		}
		c.state.UpdateFromHeartbeat(resp.GetAssignedRole(), resp.GetPeerAddr())
		return nil
	}

	if lastErr == nil {
		return errors.New("no meta addresses available")
	}
	return lastErr
}

func (c *Client) callRegister(ctx context.Context, addr string, req *metapb.RegisterNodeRequest) (*metapb.RegisterNodeResponse, error) {
	client, err := c.getClient(addr)
	if err != nil {
		return nil, err
	}
	rpcCtx, cancel := context.WithTimeout(ctx, c.cfg.RPCTimeout)
	defer cancel()
	return client.RegisterNode(rpcCtx, req)
}

func (c *Client) callHeartbeat(ctx context.Context, addr string, req *metapb.HeartbeatRequest) (*metapb.HeartbeatResponse, error) {
	client, err := c.getClient(addr)
	if err != nil {
		return nil, err
	}
	rpcCtx, cancel := context.WithTimeout(ctx, c.cfg.RPCTimeout)
	defer cancel()
	return client.Heartbeat(rpcCtx, req)
}

func (c *Client) getClient(addr string) (metapb.MetaServiceClient, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if conn, ok := c.conns[addr]; ok {
		return metapb.NewMetaServiceClient(conn), nil
	}
	conn, err := grpc.NewClient(addr, grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		return nil, fmt.Errorf("dial meta %s: %w", addr, err)
	}
	c.conns[addr] = conn
	return metapb.NewMetaServiceClient(conn), nil
}

func (c *Client) candidates() []string {
	c.mu.Lock()
	leader := c.leaderAddr
	c.mu.Unlock()

	seen := make(map[string]struct{}, len(c.cfg.MetaAddrs)+1)
	out := make([]string, 0, len(c.cfg.MetaAddrs)+1)
	if leader != "" {
		seen[leader] = struct{}{}
		out = append(out, leader)
	}
	for _, addr := range c.cfg.MetaAddrs {
		if _, ok := seen[addr]; !ok && addr != "" {
			seen[addr] = struct{}{}
			out = append(out, addr)
		}
	}
	return out
}

func (c *Client) setSession(leaderAddr, leaseID string) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if leaderAddr != "" {
		c.leaderAddr = leaderAddr
	}
	c.leaseID = leaseID
}

func (c *Client) clearLease() {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.leaseID = ""
}

func toMetaRole(role string) metapb.NodeRole {
	if role == config.RoleReplica {
		return metapb.NodeRole_ROLE_REPLICA
	}
	return metapb.NodeRole_ROLE_PRIMARY
}

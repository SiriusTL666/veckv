package config

import (
	"errors"
	"fmt"
	"net"
	"os"
	"strconv"
	"strings"
	"time"

	"veckv/gen/go/kvpb"
)

const (
	RolePrimary = "PRIMARY"
	RoleReplica = "REPLICA"

	DefaultRPCTimeout        = 1500 * time.Millisecond
	DefaultHeartbeatInterval = 1000 * time.Millisecond
	DefaultLeaseTTLSec int32 = 5
)

// Config holds runtime configuration for a kv-shard node.
type Config struct {
	NodeID            string
	ShardID           string
	Role              string
	GRPCAddr          string
	AdvertiseAddr     string
	HTTPAddr          string
	AdvertiseHTTPAddr string
	PeerAddr          string
	MetaAddrs         []string
	ReplicationMode   kvpb.ReplicationMode
	DataDir           string
	RPCTimeout        time.Duration
	HeartbeatInterval time.Duration
	LeaseTTLSec       int32
}

// LoadFromEnv reads configuration from process environment variables.
func LoadFromEnv() (Config, error) {
	return LoadFromLookup(os.LookupEnv)
}

// LoadFromLookup reads and validates configuration using the supplied env lookup function.
func LoadFromLookup(lookup func(string) (string, bool)) (Config, error) {
	getString := func(key, fallback string) string {
		if v, ok := lookup(key); ok {
			if trimmed := strings.TrimSpace(v); trimmed != "" {
				return trimmed
			}
		}
		return fallback
	}

	roleRaw := getString("ROLE", RolePrimary)
	role, err := ParseRole(roleRaw)
	if err != nil {
		return Config{}, fmt.Errorf("invalid ROLE: %w", err)
	}

	replRaw := getString("REPLICATION_MODE", "SYNC")
	replMode, err := ParseReplicationMode(replRaw)
	if err != nil {
		return Config{}, fmt.Errorf("invalid REPLICATION_MODE: %w", err)
	}

	rpcTimeout, err := parsePositiveDurationMs(lookup, "RPC_TIMEOUT_MS", DefaultRPCTimeout)
	if err != nil {
		return Config{}, err
	}

	heartbeatInterval, err := parsePositiveDurationMs(lookup, "HEARTBEAT_INTERVAL_MS", DefaultHeartbeatInterval)
	if err != nil {
		return Config{}, err
	}

	leaseTTL, err := parsePositiveInt32(lookup, "LEASE_TTL_SEC", DefaultLeaseTTLSec)
	if err != nil {
		return Config{}, err
	}

	grpcAddr := getString("GRPC_ADDR", "0.0.0.0:6000")
	advertiseAddr := getString("ADVERTISE_ADDR", grpcAddr)
	httpAddr := getString("HTTP_ADDR", "0.0.0.0:6100")
	advertiseHTTPAddr := getString("ADVERTISE_HTTP_ADDR", "")
	if advertiseHTTPAddr == "" {
		advertiseHTTPAddr = deriveAdvertiseHTTPAddr(advertiseAddr, httpAddr)
	}

	cfg := Config{
		NodeID:            getString("NODE_ID", "kv-node-1"),
		ShardID:           getString("SHARD_ID", "shard-1"),
		Role:              role,
		GRPCAddr:          grpcAddr,
		AdvertiseAddr:     advertiseAddr,
		HTTPAddr:          httpAddr,
		AdvertiseHTTPAddr: advertiseHTTPAddr,
		PeerAddr:          getString("PEER_ADDR", ""),
		MetaAddrs:         splitCommaList(getString("META_ADDRS", "")),
		ReplicationMode:   replMode,
		DataDir:           getString("DATA_DIR", "./data"),
		RPCTimeout:        rpcTimeout,
		HeartbeatInterval: heartbeatInterval,
		LeaseTTLSec:       leaseTTL,
	}

	if err := cfg.Validate(); err != nil {
		return Config{}, err
	}
	return cfg, nil
}

// ParseRole normalizes and validates a shard node role.
func ParseRole(raw string) (string, error) {
	switch strings.ToUpper(strings.TrimSpace(raw)) {
	case RolePrimary:
		return RolePrimary, nil
	case RoleReplica:
		return RoleReplica, nil
	default:
		return "", fmt.Errorf("unsupported role %q (expected PRIMARY or REPLICA)", raw)
	}
}

// ParseReplicationMode parses SYNC/REPL_SYNC/ASYNC/REPL_ASYNC into kvpb.ReplicationMode.
func ParseReplicationMode(raw string) (kvpb.ReplicationMode, error) {
	switch strings.ToUpper(strings.TrimSpace(raw)) {
	case "SYNC", "REPL_SYNC":
		return kvpb.ReplicationMode_REPL_SYNC, nil
	case "ASYNC", "REPL_ASYNC":
		return kvpb.ReplicationMode_REPL_ASYNC, nil
	default:
		return kvpb.ReplicationMode_REPL_SYNC, fmt.Errorf("unsupported replication mode %q (expected SYNC or ASYNC)", raw)
	}
}

// Validate checks that all required fields and bounds are valid.
func (c Config) Validate() error {
	if strings.TrimSpace(c.NodeID) == "" {
		return errors.New("NODE_ID must not be empty")
	}
	if strings.TrimSpace(c.ShardID) == "" {
		return errors.New("SHARD_ID must not be empty")
	}
	if _, err := ParseRole(c.Role); err != nil {
		return err
	}
	if strings.TrimSpace(c.GRPCAddr) == "" {
		return errors.New("GRPC_ADDR must not be empty")
	}
	if strings.TrimSpace(c.AdvertiseAddr) == "" {
		return errors.New("ADVERTISE_ADDR must not be empty")
	}
	if strings.TrimSpace(c.HTTPAddr) == "" {
		return errors.New("HTTP_ADDR must not be empty")
	}
	if strings.TrimSpace(c.DataDir) == "" {
		return errors.New("DATA_DIR must not be empty")
	}
	if c.RPCTimeout <= 0 {
		return errors.New("RPC_TIMEOUT_MS must be positive")
	}
	if c.HeartbeatInterval <= 0 {
		return errors.New("HEARTBEAT_INTERVAL_MS must be positive")
	}
	if c.LeaseTTLSec <= 0 {
		return errors.New("LEASE_TTL_SEC must be positive")
	}
	return nil
}

func parsePositiveDurationMs(lookup func(string) (string, bool), key string, fallback time.Duration) (time.Duration, error) {
	raw, ok := lookup(key)
	if !ok || strings.TrimSpace(raw) == "" {
		return fallback, nil
	}
	ms, err := strconv.ParseInt(strings.TrimSpace(raw), 10, 64)
	if err != nil {
		return 0, fmt.Errorf("invalid %s=%q: %w", key, raw, err)
	}
	if ms <= 0 {
		return 0, fmt.Errorf("%s must be > 0, got %d", key, ms)
	}
	return time.Duration(ms) * time.Millisecond, nil
}

func parsePositiveInt32(lookup func(string) (string, bool), key string, fallback int32) (int32, error) {
	raw, ok := lookup(key)
	if !ok || strings.TrimSpace(raw) == "" {
		return fallback, nil
	}
	v, err := strconv.ParseInt(strings.TrimSpace(raw), 10, 32)
	if err != nil {
		return 0, fmt.Errorf("invalid %s=%q: %w", key, raw, err)
	}
	if v <= 0 {
		return 0, fmt.Errorf("%s must be > 0, got %d", key, v)
	}
	return int32(v), nil
}

func splitCommaList(raw string) []string {
	if strings.TrimSpace(raw) == "" {
		return nil
	}
	parts := strings.Split(raw, ",")
	out := make([]string, 0, len(parts))
	for _, p := range parts {
		if trimmed := strings.TrimSpace(p); trimmed != "" {
			out = append(out, trimmed)
		}
	}
	if len(out) == 0 {
		return nil
	}
	return out
}

func deriveAdvertiseHTTPAddr(advertiseAddr, httpAddr string) string {
	advHost, _, err := net.SplitHostPort(advertiseAddr)
	if err != nil || advHost == "" {
		return httpAddr
	}
	_, httpPort, err := net.SplitHostPort(httpAddr)
	if err != nil || httpPort == "" {
		return httpAddr
	}
	return net.JoinHostPort(advHost, httpPort)
}

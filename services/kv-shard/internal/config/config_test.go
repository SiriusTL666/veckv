package config

import (
	"reflect"
	"testing"
	"time"

	"veckv/gen/go/kvpb"
)

func mapLookup(env map[string]string) func(string) (string, bool) {
	return func(k string) (string, bool) {
		v, ok := env[k]
		return v, ok
	}
}

func TestLoadDefaults(t *testing.T) {
	cfg, err := LoadFromLookup(mapLookup(map[string]string{}))
	if err != nil {
		t.Fatalf("LoadFromLookup() unexpected error: %v", err)
	}

	if cfg.NodeID != "kv-node-1" {
		t.Errorf("NodeID = %q, want %q", cfg.NodeID, "kv-node-1")
	}
	if cfg.ShardID != "shard-1" {
		t.Errorf("ShardID = %q, want %q", cfg.ShardID, "shard-1")
	}
	if cfg.Role != RolePrimary {
		t.Errorf("Role = %q, want %q", cfg.Role, RolePrimary)
	}
	if cfg.GRPCAddr != "0.0.0.0:6000" {
		t.Errorf("GRPCAddr = %q, want %q", cfg.GRPCAddr, "0.0.0.0:6000")
	}
	if cfg.AdvertiseAddr != "0.0.0.0:6000" {
		t.Errorf("AdvertiseAddr = %q, want %q", cfg.AdvertiseAddr, "0.0.0.0:6000")
	}
	if cfg.HTTPAddr != "0.0.0.0:6100" {
		t.Errorf("HTTPAddr = %q, want %q", cfg.HTTPAddr, "0.0.0.0:6100")
	}
	if cfg.AdvertiseHTTPAddr != "0.0.0.0:6100" {
		t.Errorf("AdvertiseHTTPAddr = %q, want %q", cfg.AdvertiseHTTPAddr, "0.0.0.0:6100")
	}
	if cfg.PeerAddr != "" {
		t.Errorf("PeerAddr = %q, want empty", cfg.PeerAddr)
	}
	if len(cfg.MetaAddrs) != 0 {
		t.Errorf("MetaAddrs = %v, want empty", cfg.MetaAddrs)
	}
	if cfg.ReplicationMode != kvpb.ReplicationMode_REPL_SYNC {
		t.Errorf("ReplicationMode = %v, want REPL_SYNC", cfg.ReplicationMode)
	}
	if cfg.DataDir != "./data" {
		t.Errorf("DataDir = %q, want %q", cfg.DataDir, "./data")
	}
	if cfg.RPCTimeout != 1500*time.Millisecond {
		t.Errorf("RPCTimeout = %v, want 1500ms", cfg.RPCTimeout)
	}
	if cfg.HeartbeatInterval != 1000*time.Millisecond {
		t.Errorf("HeartbeatInterval = %v, want 1000ms", cfg.HeartbeatInterval)
	}
	if cfg.LeaseTTLSec != 5 {
		t.Errorf("LeaseTTLSec = %d, want 5", cfg.LeaseTTLSec)
	}
}

func TestLoadDockerComposeEnv(t *testing.T) {
	env := map[string]string{
		"NODE_ID":               "kv-s1-p",
		"SHARD_ID":              "shard-1",
		"ROLE":                  "PRIMARY",
		"GRPC_ADDR":             "0.0.0.0:6000",
		"ADVERTISE_ADDR":        "kv-s1-p:6000",
		"HTTP_ADDR":             "0.0.0.0:6100",
		"PEER_ADDR":             "kv-s1-r:6000",
		"META_ADDRS":            " meta-1:5000 , meta-2:5000, , meta-3:5000 ",
		"REPLICATION_MODE":      "ASYNC",
		"DATA_DIR":              "/data",
		"RPC_TIMEOUT_MS":        "2000",
		"HEARTBEAT_INTERVAL_MS": "500",
		"LEASE_TTL_SEC":         "10",
	}

	cfg, err := LoadFromLookup(mapLookup(env))
	if err != nil {
		t.Fatalf("LoadFromLookup() unexpected error: %v", err)
	}

	if cfg.NodeID != "kv-s1-p" || cfg.ShardID != "shard-1" || cfg.Role != RolePrimary {
		t.Errorf("unexpected identity fields: %+v", cfg)
	}
	if cfg.AdvertiseAddr != "kv-s1-p:6000" {
		t.Errorf("AdvertiseAddr = %q, want %q", cfg.AdvertiseAddr, "kv-s1-p:6000")
	}
	if cfg.AdvertiseHTTPAddr != "kv-s1-p:6100" {
		t.Errorf("AdvertiseHTTPAddr = %q, want %q", cfg.AdvertiseHTTPAddr, "kv-s1-p:6100")
	}
	if cfg.PeerAddr != "kv-s1-r:6000" {
		t.Errorf("PeerAddr = %q, want %q", cfg.PeerAddr, "kv-s1-r:6000")
	}
	wantMeta := []string{"meta-1:5000", "meta-2:5000", "meta-3:5000"}
	if !reflect.DeepEqual(cfg.MetaAddrs, wantMeta) {
		t.Errorf("MetaAddrs = %v, want %v", cfg.MetaAddrs, wantMeta)
	}
	if cfg.ReplicationMode != kvpb.ReplicationMode_REPL_ASYNC {
		t.Errorf("ReplicationMode = %v, want REPL_ASYNC", cfg.ReplicationMode)
	}
	if cfg.DataDir != "/data" {
		t.Errorf("DataDir = %q, want /data", cfg.DataDir)
	}
	if cfg.RPCTimeout != 2000*time.Millisecond {
		t.Errorf("RPCTimeout = %v, want 2000ms", cfg.RPCTimeout)
	}
	if cfg.HeartbeatInterval != 500*time.Millisecond {
		t.Errorf("HeartbeatInterval = %v, want 500ms", cfg.HeartbeatInterval)
	}
	if cfg.LeaseTTLSec != 10 {
		t.Errorf("LeaseTTLSec = %d, want 10", cfg.LeaseTTLSec)
	}
}

func TestParseRoleAndReplicationMode(t *testing.T) {
	roleCases := []struct {
		in      string
		want    string
		wantErr bool
	}{
		{"PRIMARY", RolePrimary, false},
		{" primary ", RolePrimary, false},
		{"replica", RoleReplica, false},
		{"LEADER", "", true},
	}
	for _, tc := range roleCases {
		got, err := ParseRole(tc.in)
		if (err != nil) != tc.wantErr {
			t.Errorf("ParseRole(%q) error = %v, wantErr %v", tc.in, err, tc.wantErr)
			continue
		}
		if got != tc.want {
			t.Errorf("ParseRole(%q) = %q, want %q", tc.in, got, tc.want)
		}
	}

	replCases := []struct {
		in      string
		want    kvpb.ReplicationMode
		wantErr bool
	}{
		{"SYNC", kvpb.ReplicationMode_REPL_SYNC, false},
		{" repl_sync ", kvpb.ReplicationMode_REPL_SYNC, false},
		{"async", kvpb.ReplicationMode_REPL_ASYNC, false},
		{"REPL_ASYNC", kvpb.ReplicationMode_REPL_ASYNC, false},
		{"SEMI", kvpb.ReplicationMode_REPL_SYNC, true},
	}
	for _, tc := range replCases {
		got, err := ParseReplicationMode(tc.in)
		if (err != nil) != tc.wantErr {
			t.Errorf("ParseReplicationMode(%q) error = %v, wantErr %v", tc.in, err, tc.wantErr)
			continue
		}
		if !tc.wantErr && got != tc.want {
			t.Errorf("ParseReplicationMode(%q) = %v, want %v", tc.in, got, tc.want)
		}
	}
}

func TestLoadInvalidEnv(t *testing.T) {
	badEnvs := []map[string]string{
		{"ROLE": "FOLLOWER"},
		{"REPLICATION_MODE": "QUORUM"},
		{"RPC_TIMEOUT_MS": "abc"},
		{"RPC_TIMEOUT_MS": "0"},
		{"HEARTBEAT_INTERVAL_MS": "-5"},
		{"LEASE_TTL_SEC": "0"},
		{"LEASE_TTL_SEC": "notint"},
	}
	for i, env := range badEnvs {
		if _, err := LoadFromLookup(mapLookup(env)); err == nil {
			t.Errorf("case %d (%v): expected error, got nil", i, env)
		}
	}
}

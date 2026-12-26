package config

import (
	"testing"
	"time"
)

func TestLoadUsesComposeCompatibleDefaults(t *testing.T) {
	t.Setenv("HTTP_ADDR", "")
	t.Setenv("META_ADDRS", "")
	t.Setenv("EMBEDDER_ADDR", "")
	t.Setenv("DEFAULT_REPLICATION_MODE", "")
	t.Setenv("DEFAULT_INDEX_TYPE", "")
	t.Setenv("VIRTUAL_NODES", "")
	t.Setenv("SNOWFLAKE_NODE_ID", "")

	cfg, err := Load()
	if err != nil {
		t.Fatal(err)
	}
	if cfg.HTTPAddr != "0.0.0.0:8080" || cfg.VirtualNodes != 64 || cfg.SnowflakeNodeID != 0 ||
		cfg.EmbedderAddr != "embedder:7200" || cfg.DefaultReplicationMode != "SYNC" ||
		cfg.DefaultIndexType != "HNSW" || cfg.RPCTimeout != 1500*time.Millisecond ||
		len(cfg.MetaAddrs) != 3 {
		t.Fatalf("unexpected default config: %#v", cfg)
	}
}

func TestLoadRejectsInvalidVirtualNodeCount(t *testing.T) {
	t.Setenv("VIRTUAL_NODES", "0")
	if _, err := Load(); err == nil {
		t.Fatal("expected invalid virtual node count to return an error")
	}
}

func TestLoadRejectsOutOfRangeSnowflakeNodeID(t *testing.T) {
	t.Setenv("SNOWFLAKE_NODE_ID", "1024")
	if _, err := Load(); err == nil {
		t.Fatal("expected out-of-range node ID to return an error")
	}
}

func TestLoadRejectsEmptyMetaAddress(t *testing.T) {
	t.Setenv("META_ADDRS", "meta-1:5000,,meta-3:5000")
	if _, err := Load(); err == nil {
		t.Fatal("expected empty meta address to return an error")
	}
}

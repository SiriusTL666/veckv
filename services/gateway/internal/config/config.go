package config

import (
	"fmt"
	"os"
	"strconv"
	"strings"
	"time"
)

type Config struct {
	HTTPAddr               string
	MetaAddrs              []string
	EmbedderAddr           string
	DefaultReplicationMode string
	DefaultIndexType       string
	RPCTimeout             time.Duration
	VirtualNodes           int
	SnowflakeNodeID        uint16
}

func Load() (Config, error) {
	cfg := Config{
		HTTPAddr:               "0.0.0.0:8080",
		MetaAddrs:              []string{"meta-1:5000", "meta-2:5000", "meta-3:5000"},
		EmbedderAddr:           "embedder:7200",
		DefaultReplicationMode: "SYNC",
		DefaultIndexType:       "HNSW",
		RPCTimeout:             1500 * time.Millisecond,
		VirtualNodes:           64,
	}

	if value := os.Getenv("HTTP_ADDR"); value != "" {
		cfg.HTTPAddr = value
	}
	if value := os.Getenv("META_ADDRS"); value != "" {
		cfg.MetaAddrs = nil
		for _, address := range strings.Split(value, ",") {
			address = strings.TrimSpace(address)
			if address == "" {
				return Config{}, fmt.Errorf("META_ADDRS must contain non-empty addresses")
			}
			cfg.MetaAddrs = append(cfg.MetaAddrs, address)
		}
	}
	if value := os.Getenv("EMBEDDER_ADDR"); value != "" {
		cfg.EmbedderAddr = value
	}
	if value := os.Getenv("DEFAULT_REPLICATION_MODE"); value != "" {
		value = strings.ToUpper(value)
		if value != "SYNC" && value != "ASYNC" {
			return Config{}, fmt.Errorf("DEFAULT_REPLICATION_MODE must be SYNC or ASYNC")
		}
		cfg.DefaultReplicationMode = value
	}
	if value := os.Getenv("DEFAULT_INDEX_TYPE"); value != "" {
		value = strings.ToUpper(value)
		if value != "HNSW" && value != "FLAT" {
			return Config{}, fmt.Errorf("DEFAULT_INDEX_TYPE must be HNSW or FLAT")
		}
		cfg.DefaultIndexType = value
	}

	if value := os.Getenv("VIRTUAL_NODES"); value != "" {
		virtualNodes, err := strconv.Atoi(value)
		if err != nil || virtualNodes < 1 {
			return Config{}, fmt.Errorf("VIRTUAL_NODES must be a positive integer")
		}
		cfg.VirtualNodes = virtualNodes
	}

	if value := os.Getenv("SNOWFLAKE_NODE_ID"); value != "" {
		nodeID, err := strconv.ParseUint(value, 10, 10)
		if err != nil {
			return Config{}, fmt.Errorf("SNOWFLAKE_NODE_ID must be an integer between 0 and 1023")
		}
		cfg.SnowflakeNodeID = uint16(nodeID)
	}

	return cfg, nil
}

package main

import (
	"context"
	"flag"
	"fmt"
	"os"
	"strings"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"

	"veckv/gen/go/metapb"
)

// meta-ctl is a lightweight CLI to inspect and interact with the 3-node meta-raft cluster
// during local development or live defense debugging.
func main() {
	addrsFlag := flag.String("addrs", "127.0.0.1:5001,127.0.0.1:5002,127.0.0.1:5003", "comma-separated meta-raft gRPC addresses")
	flag.Parse()

	args := flag.Args()
	if len(args) == 0 {
		usage()
		os.Exit(1)
	}

	addrs := strings.Split(*addrsFlag, ",")
	switch args[0] {
	case "status":
		cmdStatus(addrs)
	case "put":
		if len(args) < 3 {
			fmt.Println("usage: meta-ctl put <key> <value>")
			os.Exit(1)
		}
		cmdPut(addrs, args[1], args[2])
	case "get":
		if len(args) < 2 {
			fmt.Println("usage: meta-ctl get <key>")
			os.Exit(1)
		}
		cmdGet(addrs, args[1])
	case "topo":
		cmdTopo(addrs)
	default:
		usage()
		os.Exit(1)
	}
}

func usage() {
	fmt.Println("VecKV meta-ctl — Raft-KV Control Plane CLI")
	fmt.Println("Commands:")
	fmt.Println("  status             Query GetRaftStatus from all meta nodes")
	fmt.Println("  put <key> <val>    Strong-consistent Raft KV write")
	fmt.Println("  get <key>          Linearizable KV read")
	fmt.Println("  topo               Print current shard topology & leases")
}

func dial(addr string) (*grpc.ClientConn, metapb.MetaServiceClient, error) {
	conn, err := grpc.NewClient(strings.TrimSpace(addr), grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		return nil, nil, err
	}
	return conn, metapb.NewMetaServiceClient(conn), nil
}

func cmdStatus(addrs []string) {
	fmt.Printf("%-18s %-10s %-10s %-6s %-10s %-8s %-8s\n", "ADDR", "NODE_ID", "ROLE", "TERM", "LEADER", "COMMIT", "LOG_LEN")
	for _, addr := range addrs {
		conn, client, err := dial(addr)
		if err != nil {
			fmt.Printf("%-18s OFFLINE (%v)\n", addr, err)
			continue
		}
		ctx, cancel := context.WithTimeout(context.Background(), 1*time.Second)
		resp, err := client.GetRaftStatus(ctx, &metapb.GetRaftStatusRequest{})
		cancel()
		_ = conn.Close()
		if err != nil {
			fmt.Printf("%-18s OFFLINE\n", addr)
			continue
		}
		fmt.Printf("%-18s %-10s %-10s %-6d %-10s %-8d %-8d\n",
			addr, resp.NodeId, resp.Role.String(), resp.Term, resp.LeaderId, resp.CommitIndex, resp.LogLength)
	}
}

func cmdPut(addrs []string, key, val string) {
	for _, addr := range addrs {
		conn, client, err := dial(addr)
		if err != nil {
			continue
		}
		ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		resp, err := client.MetaPut(ctx, &metapb.MetaPutRequest{Key: key, Value: []byte(val)})
		cancel()
		_ = conn.Close()
		if err == nil && resp.Ok {
			fmt.Printf("OK (leader=%s term=%d) %s=%s\n", resp.LeaderId, resp.Term, key, val)
			return
		}
	}
	fmt.Println("FAILED: no reachable Raft leader")
	os.Exit(1)
}

func cmdGet(addrs []string, key string) {
	for _, addr := range addrs {
		conn, client, err := dial(addr)
		if err != nil {
			continue
		}
		ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		resp, err := client.MetaGet(ctx, &metapb.MetaGetRequest{Key: key})
		cancel()
		_ = conn.Close()
		if err == nil {
			if resp.Found {
				fmt.Printf("FOUND (leader=%s term=%d) %s=%s\n", resp.LeaderId, resp.Term, key, string(resp.Value))
			} else {
				fmt.Printf("NOT FOUND (leader=%s term=%d)\n", resp.LeaderId, resp.Term)
			}
			return
		}
	}
	fmt.Println("FAILED: no reachable meta node")
	os.Exit(1)
}

func cmdTopo(addrs []string) {
	for _, addr := range addrs {
		conn, client, err := dial(addr)
		if err != nil {
			continue
		}
		ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		resp, err := client.GetClusterTopology(ctx, &metapb.GetTopologyRequest{})
		cancel()
		_ = conn.Close()
		if err == nil {
			fmt.Printf("Topology version=%d leader=%s term=%d nodes=%d\n", resp.Version, resp.LeaderId, resp.Term, len(resp.AllNodes))
			for _, n := range resp.AllNodes {
				fmt.Printf("  - %-10s shard=%-8s type=%-14s role=%-12s alive=%-5v seq=%d addr=%s\n",
					n.NodeId, n.ShardId, n.ServiceType.String(), n.Role.String(), n.Alive, n.LastSeq, n.GrpcAddr)
			}
			return
		}
	}
	fmt.Println("FAILED: no reachable meta node")
	os.Exit(1)
}

package main

import (
	"context"
	"log"
	"net"
	"net/http"
	"os"
	"os/signal"
	"strings"
	"syscall"
	"time"

	"google.golang.org/grpc"

	"veckv/gen/go/metapb"
	"veckv/services/meta-raft/internal/raft"
	"veckv/services/meta-raft/internal/server"
	"veckv/services/meta-raft/internal/statemachine"
)

func envOrDefault(key, def string) string {
	if v := strings.TrimSpace(os.Getenv(key)); v != "" {
		return v
	}
	return def
}

// parsePeers parses "meta-1=meta-1:5000,meta-2=meta-2:5000,meta-3=meta-3:5000".
func parsePeers(raw string) map[string]string {
	out := make(map[string]string)
	for _, part := range strings.Split(raw, ",") {
		part = strings.TrimSpace(part)
		if part == "" {
			continue
		}
		kv := strings.SplitN(part, "=", 2)
		if len(kv) == 2 {
			id := strings.TrimSpace(kv[0])
			addr := strings.TrimSpace(kv[1])
			if id != "" && addr != "" {
				out[id] = addr
			}
		}
	}
	return out
}

func main() {
	nodeID := envOrDefault("NODE_ID", "meta-1")
	grpcAddr := envOrDefault("GRPC_ADDR", "0.0.0.0:5000")
	advertiseAddr := envOrDefault("ADVERTISE_ADDR", nodeID+":5000")
	httpAddr := envOrDefault("HTTP_ADDR", "0.0.0.0:5100")
	peersRaw := envOrDefault("PEERS", nodeID+"="+advertiseAddr)
	dataDir := envOrDefault("DATA_DIR", "./data/"+nodeID)

	peers := parsePeers(peersRaw)
	log.Printf("[%s] booting meta-raft (grpc=%s advertise=%s http=%s peers=%v data=%s)",
		nodeID, grpcAddr, advertiseAddr, httpAddr, peers, dataDir)

	sm := statemachine.NewMetaStateMachine()
	transport := raft.NewGRPCTransport()
	defer transport.Close()

	leaseMonitor := server.NewLeaseMonitor(sm, 1*time.Second, 5*time.Second)

	raftNode, err := raft.NewNode(raft.Config{
		NodeID:             nodeID,
		AdvertiseAddr:      advertiseAddr,
		Peers:              peers,
		DataDir:            dataDir,
		ElectionTimeoutMin: 300 * time.Millisecond,
		ElectionTimeoutMax: 600 * time.Millisecond,
		HeartbeatInterval:  100 * time.Millisecond,
		RPCTimeout:         800 * time.Millisecond,
		SnapshotThreshold:  500,
	}, sm, transport, leaseMonitor.OnLeaderChange)
	if err != nil {
		log.Fatalf("[%s] failed to init raft node: %v", nodeID, err)
	}
	leaseMonitor.BindNode(raftNode)

	metaServer := server.NewMetaServer(raftNode, sm, leaseMonitor)
	defer metaServer.Close()

	grpcServer := grpc.NewServer()
	metapb.RegisterMetaServiceServer(grpcServer, metaServer)
	metapb.RegisterRaftInternalServiceServer(grpcServer, raft.NewInternalServer(raftNode))

	lis, err := net.Listen("tcp", grpcAddr)
	if err != nil {
		log.Fatalf("[%s] failed to listen gRPC on %s: %v", nodeID, grpcAddr, err)
	}

	httpServer := &http.Server{
		Addr:    httpAddr,
		Handler: server.NewHTTPHandler(raftNode, sm),
	}

	// Start servers before Raft starts sending/receiving RPCs
	go func() {
		log.Printf("[%s] gRPC listening on %s", nodeID, grpcAddr)
		if err := grpcServer.Serve(lis); err != nil {
			log.Fatalf("[%s] gRPC serve error: %v", nodeID, err)
		}
	}()

	go func() {
		log.Printf("[%s] HTTP health/status listening on %s", nodeID, httpAddr)
		if err := httpServer.ListenAndServe(); err != nil && err != http.ErrServerClosed {
			log.Fatalf("[%s] HTTP serve error: %v", nodeID, err)
		}
	}()

	raftNode.Start()
	leaseMonitor.Start()

	sigCh := make(chan os.Signal, 1)
	signal.Notify(sigCh, syscall.SIGINT, syscall.SIGTERM)
	sig := <-sigCh
	log.Printf("[%s] received signal %v, shutting down gracefully...", nodeID, sig)

	leaseMonitor.Stop()
	raftNode.Stop()
	grpcServer.GracefulStop()
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	_ = httpServer.Shutdown(ctx)
}

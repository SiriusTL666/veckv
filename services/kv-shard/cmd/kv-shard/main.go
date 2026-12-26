package main

import (
	"context"
	"errors"
	"log/slog"
	"net"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"

	"google.golang.org/grpc"

	"veckv/gen/go/kvpb"
	"veckv/gen/go/metapb"
	"veckv/services/kv-shard/internal/config"
	"veckv/services/kv-shard/internal/meta"
	"veckv/services/kv-shard/internal/replication"
	"veckv/services/kv-shard/internal/server"
	"veckv/services/kv-shard/internal/storage"
)

type metaStateBridge struct {
	store *storage.Store
	repl  *replication.Manager
}

func (b *metaStateBridge) Stats() (uint64, uint64) {
	return b.store.Stats()
}

func (b *metaStateBridge) Role() string {
	return b.repl.Role()
}

func (b *metaStateBridge) UpdateFromHeartbeat(assignedRole metapb.NodeRole, peerAddr string) {
	b.repl.UpdateFromHeartbeat(assignedRole, peerAddr)
}

func main() {
	cfg, err := config.LoadFromEnv()
	if err != nil {
		slog.Error("failed to load config", "err", err)
		os.Exit(1)
	}

	store, err := storage.Open(cfg.DataDir)
	if err != nil {
		slog.Error("failed to open storage", "data_dir", cfg.DataDir, "err", err)
		os.Exit(1)
	}
	defer func() {
		if err := store.Close(); err != nil {
			slog.Error("failed to close storage", "err", err)
		}
	}()

	replMgr := replication.NewManager(
		cfg.NodeID,
		cfg.Role,
		cfg.PeerAddr,
		cfg.ReplicationMode,
		cfg.RPCTimeout,
		store,
	)
	replMgr.Start()
	defer func() {
		if err := replMgr.Close(); err != nil {
			slog.Error("failed to close replication manager", "err", err)
		}
	}()

	grpcLis, err := net.Listen("tcp", cfg.GRPCAddr)
	if err != nil {
		slog.Error("failed to listen gRPC", "addr", cfg.GRPCAddr, "err", err)
		os.Exit(1)
	}

	grpcServer := grpc.NewServer()
	kvpb.RegisterKVServiceServer(grpcServer, server.NewKVServer(cfg.NodeID, cfg.ShardID, store, replMgr))

	httpServer := &http.Server{
		Addr:    cfg.HTTPAddr,
		Handler: server.NewHTTPHandler(cfg.NodeID, replMgr.Role),
	}

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	errCh := make(chan error, 2)
	go func() {
		slog.Info("starting KV gRPC server", "node_id", cfg.NodeID, "shard_id", cfg.ShardID, "role", cfg.Role, "addr", cfg.GRPCAddr)
		if err := grpcServer.Serve(grpcLis); err != nil {
			errCh <- err
		}
	}()
	go func() {
		slog.Info("starting HTTP health server", "node_id", cfg.NodeID, "addr", cfg.HTTPAddr)
		if err := httpServer.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
			errCh <- err
		}
	}()

	// Catch up missing WAL entries from peer on startup/restart.
	replMgr.StartCatchUpLoop(ctx)

	// Start Meta-Raft registration & lease heartbeat.
	metaClient := meta.NewClient(cfg, &metaStateBridge{store: store, repl: replMgr})
	metaClient.Start(ctx)
	defer func() {
		if err := metaClient.Close(); err != nil {
			slog.Error("failed to close meta client", "err", err)
		}
	}()

	sigCh := make(chan os.Signal, 1)
	signal.Notify(sigCh, os.Interrupt, syscall.SIGTERM)

	select {
	case sig := <-sigCh:
		slog.Info("received shutdown signal", "signal", sig.String())
	case srvErr := <-errCh:
		slog.Error("server exited unexpectedly", "err", srvErr)
	}

	cancel()

	shutdownCtx, shutdownCancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer shutdownCancel()
	if err := httpServer.Shutdown(shutdownCtx); err != nil {
		slog.Warn("HTTP server shutdown error", "err", err)
	}

	stopped := make(chan struct{})
	go func() {
		grpcServer.GracefulStop()
		close(stopped)
	}()
	select {
	case <-stopped:
	case <-time.After(3 * time.Second):
		grpcServer.Stop()
	}

	slog.Info("kv-shard shutdown complete", "node_id", cfg.NodeID)
}

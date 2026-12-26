package main

import (
	"context"
	"errors"
	"log"
	"net/http"
	"os/signal"
	"syscall"
	"time"

	"veckv/services/gateway/internal/application"
	"veckv/services/gateway/internal/config"
	"veckv/services/gateway/internal/httpapi"
	"veckv/services/gateway/internal/idgen"
	"veckv/services/gateway/internal/routing"
	"veckv/services/gateway/internal/rpcbackend"
)

func main() {
	cfg, err := config.Load()
	if err != nil {
		log.Fatalf("load configuration: %v", err)
	}
	backend, err := rpcbackend.New(cfg)
	if err != nil {
		log.Fatalf("create gRPC backend: %v", err)
	}
	defer func() {
		if err := backend.Close(); err != nil {
			log.Printf("close gRPC backend: %v", err)
		}
	}()

	idGenerator, err := idgen.New(cfg.SnowflakeNodeID)
	if err != nil {
		log.Fatalf("create Snowflake generator: %v", err)
	}
	ring, err := routing.NewHashRing(cfg.VirtualNodes)
	if err != nil {
		log.Fatalf("create consistent hash ring: %v", err)
	}
	service, err := application.NewService(backend, idGenerator, ring)
	if err != nil {
		log.Fatalf("create gateway service: %v", err)
	}
	if err := service.SetDefaults(cfg.DefaultReplicationMode, cfg.DefaultIndexType); err != nil {
		log.Fatalf("configure gateway defaults: %v", err)
	}

	server := &http.Server{
		Addr:              cfg.HTTPAddr,
		Handler:           httpapi.NewRouter(service),
		ReadHeaderTimeout: 5 * time.Second,
	}

	shutdownContext, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()
	if err := backend.Start(shutdownContext); err != nil {
		log.Fatalf("start topology discovery: %v", err)
	}

	serverErrors := make(chan error, 1)
	go func() {
		log.Printf("gateway listening on %s", cfg.HTTPAddr)
		serverErrors <- server.ListenAndServe()
	}()

	select {
	case err := <-serverErrors:
		if !errors.Is(err, http.ErrServerClosed) {
			log.Fatalf("gateway server: %v", err)
		}
	case <-shutdownContext.Done():
		shutdownContext, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		if err := server.Shutdown(shutdownContext); err != nil {
			log.Printf("gateway shutdown: %v", err)
		}
	}
}

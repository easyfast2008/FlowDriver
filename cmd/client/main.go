package main

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"flag"
	"log"

	"github.com/NullLatency/flow-driver/internal/app"
	"github.com/NullLatency/flow-driver/internal/config"
	"github.com/NullLatency/flow-driver/internal/transport"
)

func generateSessionID() string {
	b := make([]byte, 16)
	if _, err := rand.Read(b); err != nil {
		log.Printf("Warning: CSPRNG error: %v", err)
	}
	return hex.EncodeToString(b)
}

func main() {
	var configPath, gcPath string
	flag.StringVar(&configPath, "c", "config.json", "Path to config file")
	flag.StringVar(&gcPath, "gc", "credentials.json", "Path to Google Service Account JSON")
	flag.Parse()

	log.Println("Starting Flow Client...")
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	appCfg, err := config.Load(configPath)
	if err != nil {
		log.Fatalf("Failed to load config: %v", err)
	}

	backend, err := app.InitBackend(ctx, appCfg, gcPath)
	if err != nil {
		log.Fatalf("%v", err)
	}

	if err := app.EnsureFolder(ctx, appCfg, backend, configPath); err != nil {
		log.Fatalf("%v", err)
	}

	cid := appCfg.ClientID
	if cid == "" {
		cid = generateSessionID()[:8]
	}
	engine := transport.NewEngine(backend, true, cid)
	if appCfg.RefreshRateMs > 0 {
		engine.SetPollRate(appCfg.RefreshRateMs)
	}
	if appCfg.FlushRateMs > 0 {
		engine.SetFlushRate(appCfg.FlushRateMs)
	}
	engine.Start(ctx)

	if err := app.RunClient(ctx, appCfg, engine); err != nil {
		log.Fatalf("Client failed: %v", err)
	}

	app.WaitForSignal()
	log.Println("Shutting down client...")
	cancel()
}

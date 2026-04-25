package main

import (
	"context"
	"flag"
	"log"

	"github.com/NullLatency/flow-driver/internal/app"
	"github.com/NullLatency/flow-driver/internal/config"
	"github.com/NullLatency/flow-driver/internal/transport"
)

func main() {
	var configPath, gcPath string
	flag.StringVar(&configPath, "c", "config.json", "Path to config file")
	flag.StringVar(&gcPath, "gc", "credentials.json", "Path to Google Service Account JSON")
	flag.Parse()

	log.Println("Starting Flow Server...")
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

	engine := transport.NewEngine(backend, false, "")
	if appCfg.RefreshRateMs > 0 {
		engine.SetPollRate(appCfg.RefreshRateMs)
	}
	if appCfg.FlushRateMs > 0 {
		engine.SetFlushRate(appCfg.FlushRateMs)
	}

	app.RunServer(ctx, appCfg, engine)
	engine.Start(ctx)

	app.WaitForSignal()
	log.Println("Shutting down server...")
	cancel()
}

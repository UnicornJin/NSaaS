package main

import (
	"context"
	"flag"
	"log"
	"os"
	"os/signal"
	"syscall"
)

func main() {
	log.SetFlags(log.LstdFlags | log.Lmsgprefix)
	log.SetPrefix("nsaas-worker ")

	configPath := flag.String("config", defaultConfigPath(), "path to worker config YAML")
	version := flag.Bool("version", false, "print version and exit")
	flag.Parse()

	if *version {
		log.Printf("version %s", agentVersion)
		return
	}

	cfg, err := LoadConfig(*configPath)
	if err != nil {
		log.Fatalf("config: %v", err)
	}

	agent := NewAgent(cfg)

	ctx, cancel := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer cancel()

	// SIGUSR1 / SIGUSR2 toggle local pause/resume (in addition to the HTTP port).
	signals := make(chan os.Signal, 4)
	signal.Notify(signals, syscall.SIGUSR1, syscall.SIGUSR2)
	go func() {
		for sig := range signals {
			if sig == syscall.SIGUSR1 {
				agent.setPaused(true)
			} else {
				agent.setPaused(false)
			}
		}
	}()

	if err := agent.Run(ctx); err != nil {
		log.Fatalf("run: %v", err)
	}
	log.Printf("stopped")
}

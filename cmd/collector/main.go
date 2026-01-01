package main

import (
	"context"
	"databot/internal/broker/flattrade"
	"databot/internal/config"
	"databot/internal/model"
	"databot/internal/service"
	"databot/internal/storage/files"
	"log"
	"os"
	"os/signal"
	"syscall"
	"time"
)

func main() {
	log.Println("Starting Databot Collector...")

	// 1. Load Configuration
	cfg, err := config.LoadConfig("config.json")
	if err != nil {
		log.Fatalf("Failed to load config: %v", err)
	}

	// 2. Initialize Components
	scripLoader := service.NewScripLoader(cfg)
	brokerClient := flattrade.NewFlattradeClient(cfg)
	resolver := service.NewInstrumentResolver(brokerClient, cfg, scripLoader)

	// Storage
	repo, err := files.NewFileStorage("data")
	if err != nil {
		log.Fatalf("Failed to initialize storage: %v", err)
	}

	// 3. Resolve Instruments (Prerequisite Phase)
	ctx := context.Background()
	log.Println("Resolving instruments...")
	subs, err := resolver.ResolveSubscriptions(ctx)
	if err != nil {
		log.Fatalf("Failed to resolve instruments: %v", err)
	}
	log.Printf("Resolved %d instruments to subscribe.", len(subs))

	// 4. Main Scheduler Loop
	// Handle graceful shutdown
	sigChan := make(chan os.Signal, 1)
	signal.Notify(sigChan, syscall.SIGINT, syscall.SIGTERM)

	ticker := time.NewTicker(1 * time.Minute)
	defer ticker.Stop()

	isConnected := false

	log.Println("Entering main loop. Waiting for market hours...")

	for {
		select {
		case <-sigChan:
			log.Println("Shutdown signal received.")
			if isConnected {
				brokerClient.Close()
			}
			return

		case <-ticker.C:
			now := time.Now()

			// Simple Time Check
			start := parseTime(now, cfg.MarketStartTime)
			end := parseTime(now, cfg.MarketEndTime)

			if isMarketOpen(now, start, end) {
				if !isConnected {
					log.Println("Market is OPEN. connecting...")

					// Connect
					if err := brokerClient.Connect(ctx); err != nil {
						log.Printf("Connection failed: %v", err)
						continue
					}

					// Subscribe
					log.Println("Subscribing...")
					if err := brokerClient.Subscribe(subs); err != nil {
						log.Printf("Subscription failed: %v", err)
						brokerClient.Close()
						continue
					}

					// Start Consumer
					go func() {
						stream := brokerClient.StreamRaw()
						// Buffer for batch writing?
						// For now, write immediately or in small batches handled by OS/Buffer
						// We can just loop and write.
						// Note: SaveRaw expects a slice. We can optimize this later.

						for msg := range stream {
							if err := repo.SaveRaw(ctx, []model.RawMarketData{msg}); err != nil {
								log.Printf("Save error: %v", err)
							}
						}
						log.Println("Stream ended.")
						isConnected = false
					}()

					isConnected = true
				}
			} else {
				if isConnected {
					log.Println("Market CLOSED. Disconnecting...")
					brokerClient.Close()
					isConnected = false
				}
			}
		}
	}
}

func parseTime(current time.Time, timeStr string) time.Time {
	t, _ := time.Parse("15:04", timeStr)
	return time.Date(current.Year(), current.Month(), current.Day(), t.Hour(), t.Minute(), 0, 0, current.Location())
}

func isMarketOpen(now, start, end time.Time) bool {
	return now.After(start) && now.Before(end)
}

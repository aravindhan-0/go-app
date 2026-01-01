package model

import "time"

// RawMarketData represents the unprocessed message from the broker
type RawMarketData struct {
	Timestamp time.Time
	BrokerID  string
	Symbol    string
	Payload   []byte // Binary payload for Dhan
}

// Subscription represents an instrument to subscribe to
type Subscription struct {
	Symbol   string
	Exchange string // Needed for Dhan (e.g., "NSE_EQ")
	ID       string // Needed for Dhan (e.g., "1333")
	Level    string // "L1" (15), "L2" (17), "FULL" (21)
}

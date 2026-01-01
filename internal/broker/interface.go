package broker

import (
	"context"
	"databot/internal/model"
)

// MarketDataProvider defines the behavior for any broker plugin
type MarketDataProvider interface {
	ID() string

	// Connect calls the broker to establish a session (REST or WS)
	Connect(ctx context.Context) error

	// GetLTP fetches the Last Traded Price for a list of instruments (REST)
	// Useful for initial setup (calculating strikes)
	GetLTP(ctx context.Context, instruments []model.Subscription) (map[string]float64, error)

	// Subscribe subscribes to a list of symbols with their specific levels (WS)
	Subscribe(subscriptions []model.Subscription) error

	// StreamRaw returns a read-only channel of raw messages (WS)
	StreamRaw() <-chan model.RawMarketData

	// Close cleans up connections
	Close() error
}

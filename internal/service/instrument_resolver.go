package service

import (
	"context"
	"databot/internal/broker"
	"databot/internal/config"
	"databot/internal/model"
	"fmt"
	"math"
	"time"
)

// IndexMap maps common names to Dhan Security IDs for IDX_I (hardcoded for MVP)
var IndexMap = map[string]string{
	"NIFTY":     "13",
	"BANKNIFTY": "25",
	"FINNIFTY":  "27", // Verify ID
}

// IndexStep maps Index name to its Strike Price Step
var IndexStep = map[string]float64{
	"NIFTY":     50.0,
	"BANKNIFTY": 100.0,
	"FINNIFTY":  50.0,
}

type InstrumentResolver struct {
	broker      broker.MarketDataProvider
	cfg         *config.Config
	scripLoader *ScripLoader
}

func NewInstrumentResolver(b broker.MarketDataProvider, cfg *config.Config, sl *ScripLoader) *InstrumentResolver {
	return &InstrumentResolver{
		broker:      b,
		cfg:         cfg,
		scripLoader: sl,
	}
}

func (s *InstrumentResolver) ResolveSubscriptions(ctx context.Context) ([]model.Subscription, error) {
	// Ensure ScripLoader is ready
	if !s.scripLoader.IsReady {
		fmt.Println("Downloading Master Scrip...")
		if err := s.scripLoader.Load(); err != nil {
			return nil, fmt.Errorf("failed to load master scrip: %w", err)
		}
		fmt.Println("Master Scrip Loaded.")
	}

	// 1. Prepare Index subscriptions to fetch LTP
	var indexSubs []model.Subscription
	for _, name := range s.cfg.InstrumentSettings.Indices {
		id, ok := IndexMap[name]
		if !ok {
			return nil, fmt.Errorf("unknown index: %s", name)
		}
		indexSubs = append(indexSubs, model.Subscription{
			Symbol:   name,
			Exchange: "IDX_I",
			ID:       id,
			Level:    "L1",
		})
	}

	// 2. Fetch LTP for Indices
	ltps, err := s.broker.GetLTP(ctx, indexSubs)
	if err != nil {
		return nil, fmt.Errorf("failed to fetch index ltp: %w", err)
	}

	// 3. Calculate Strikes and build final subscription list
	var finalSubs []model.Subscription

	// Determine Expiry: For MVP, hardcoding next Thursday logic or simplified "Current Expiry"
	// Ideally, this should be configurable or dynamic.
	// Let's assume we want the *nearest* expiry.
	// We need a helper to find the valid expiry date string.
	// For now, let's use a PLACEHOLDER variable for Expiry Date that fits the CSV format "YYYY-MM-DD".
	// NOTE: You must update this logic to be dynamic in production!

	// Temporarily hardcoded for context of "Jan 2024" example or dynamic calculation?
	// Let's do a simple calculation: Find next Thursday.
	expiryDate := GetNextThursday(time.Now()).Format("2006-01-02")
	fmt.Printf("Resolving for Expiry: %s\n", expiryDate)

	for _, sub := range indexSubs {
		ltp, ok := ltps[sub.ID]
		if !ok {
			continue
		}

		step := IndexStep[sub.Symbol]
		atm := roundToNearest(ltp, step)

		// Create specific list of strikes
		n := s.cfg.InstrumentSettings.Strikes
		for i := -n; i <= n; i++ {
			strike := atm + (float64(i) * step)

			// Resolve Call Option (CE)
			if id, found := s.scripLoader.FindOptionID(sub.Symbol, strike, "CE", expiryDate); found {
				finalSubs = append(finalSubs, model.Subscription{
					Symbol:   fmt.Sprintf("%s %.0f CE", sub.Symbol, strike),
					Exchange: "NSE_FNO",
					ID:       id,
					Level:    s.cfg.InstrumentSettings.DataLevel, // e.g. "L2"
				})
			} else {
				// Fallback or Log warning
				// fmt.Printf("Warn: ID not found for %s %.2f CE %s\n", sub.Symbol, strike, expiryDate)
			}

			// Resolve Put Option (PE)
			if id, found := s.scripLoader.FindOptionID(sub.Symbol, strike, "PE", expiryDate); found {
				finalSubs = append(finalSubs, model.Subscription{
					Symbol:   fmt.Sprintf("%s %.0f PE", sub.Symbol, strike),
					Exchange: "NSE_FNO",
					ID:       id,
					Level:    s.cfg.InstrumentSettings.DataLevel,
				})
			}
		}
	}

	return finalSubs, nil
}

// GetNextThursday finds the next Thursday from the given time
func GetNextThursday(t time.Time) time.Time {
	for t.Weekday() != time.Thursday {
		t = t.AddDate(0, 0, 1)
	}
	return t
}

func roundToNearest(val, step float64) float64 {
	return math.Round(val/step) * step
}

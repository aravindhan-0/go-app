package config

import (
	"encoding/json"
	"os"
)

// Config holds the application configuration
type Config struct {
	BrokerName         string             `json:"broker_name"`
	AuthToken          string             `json:"auth_token"`
	ClientID           string             `json:"client_id"`
	MarketStartTime    string             `json:"market_start_time"` // "09:15"
	MarketEndTime      string             `json:"market_end_time"`   // "15:30"
	MasterScripURLs    []string           `json:"master_scrip_urls"`
	InstrumentSettings InstrumentSettings `json:"instrument_settings"`
}

type InstrumentSettings struct {
	FilePath  string   `json:"file_path"`  // Path to static file (optional or fallback)
	Indices   []string `json:"indices"`    // e.g. ["NIFTY", "BANKNIFTY"]
	Strikes   int      `json:"strikes"`    // e.g. 5 (means ATM +/- 5)
	DataLevel string   `json:"data_level"` // e.g. "L2"
}

// LoadConfig reads configuration from a JSON file
func LoadConfig(path string) (*Config, error) {
	file, err := os.Open(path)
	if err != nil {
		return nil, err
	}
	defer file.Close()

	decoder := json.NewDecoder(file)
	cfg := &Config{}
	err = decoder.Decode(cfg)
	if err != nil {
		return nil, err
	}

	return cfg, nil
}

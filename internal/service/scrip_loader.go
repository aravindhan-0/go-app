package service

import (
	"encoding/csv"
	"fmt"
	"io"
	"net/http"
	"os"
	"strconv"
	"strings"
	"sync"

	"databot/internal/config" // Added this import
)

const MasterScripURL = "https://images.dhan.co/api-data/api-scrip-master.csv"

type ScripLoader struct {
	mu        sync.RWMutex
	OptionMap map[string]string // Key: "Symbol|Expiry|Strike|Type" -> SecurityID
	IsReady   bool
	cfg       *config.Config // Added config field
}

func NewScripLoader(cfg *config.Config) *ScripLoader {
	return &ScripLoader{
		OptionMap: make(map[string]string),
		cfg:       cfg, // Initialize config
	}
}

// Load downloads and parses the CSV
func (s *ScripLoader) Load() error {
	s.mu.Lock()
	defer s.mu.Unlock()

	// Download
	resp, err := http.Get(MasterScripURL)
	if err != nil {
		return fmt.Errorf("failed to download master scrip: %w", err)
	}
	defer resp.Body.Close()

	if resp.StatusCode != http.StatusOK {
		return fmt.Errorf("bad status: %s", resp.Status)
	}

	return s.parseCSV(resp.Body)
}

func (s *ScripLoader) parseCSV(r io.Reader) error {
	// Create Debug File
	if err := os.MkdirAll("data", 0755); err != nil {
		return err
	}
	f, err := os.Create("data/debug_scrip_filtered.csv")
	if err != nil {
		return fmt.Errorf("failed to create debug file: %w", err)
	}
	defer f.Close()

	csvWriter := csv.NewWriter(f)
	defer csvWriter.Flush()

	// Write Header to debug file
	// Assuming standard columns for debug visibility, or just write what we parse
	// Let's write the raw record structure or specific fields.
	// Writing raw record is easiest if we had it, but reader.Read() gives []string.
	// We'll write the filtered raw records.

	reader := csv.NewReader(r)

	// Read Header
	header, err := reader.Read()
	if err != nil {
		return err
	}
	// Write Header to debug
	csvWriter.Write(header)

	for {
		record, err := reader.Read()
		if err == io.EOF {
			break
		}
		if err != nil {
			continue // specific line error
		}

		// Check basic length
		if len(record) < 8 {
			continue
		}

		// Filter for NSE_FNO
		exchange := record[0]
		if exchange != "NSE_FNO" {
			continue
		}

		symbol := record[2] // e.g. NIFTY

		// Filter by Configured Indices (Optimized Loading & Debugging)
		if !s.isConfiguredSymbol(symbol) {
			continue
		}

		// Write to Debug File
		csvWriter.Write(record)

		id := record[1]
		expiryStr := record[5] // e.g. "2024-01-25 14:30:00"
		strikeStr := record[6]
		optType := record[7] // CE or PE

		strikeVal, _ := strconv.ParseFloat(strikeStr, 64)
		formattedStrike := fmt.Sprintf("%.2f", strikeVal)

		key := fmt.Sprintf("%s|%s|%s|%s", symbol, formattedStrike, optType, parseExpiryDate(expiryStr))

		s.OptionMap[key] = id
	}

	s.IsReady = true
	return nil
}

func (s *ScripLoader) isConfiguredSymbol(sym string) bool {
	for _, idx := range s.cfg.InstrumentSettings.Indices {
		if idx == sym {
			return true
		}
	}
	return false
}

func parseExpiryDate(ts string) string {
	// "2024-01-25 14:30:00" -> "2024-01-25"
	parts := strings.Split(ts, " ")
	if len(parts) > 0 {
		return parts[0]
	}
	return ts
}

// FindOptionID returns the SecurityID for a given option parameters
func (s *ScripLoader) FindOptionID(symbol string, strike float64, optType string, expiry string) (string, bool) {
	s.mu.RLock()
	defer s.mu.RUnlock()

	key := fmt.Sprintf("%s|%.2f|%s|%s", symbol, strike, optType, expiry)
	id, ok := s.OptionMap[key]
	return id, ok
}

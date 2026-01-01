package service

import (
	"encoding/csv"
	"fmt"
	"io"
	"log"
	"net/http"
	"os"
	"strconv"
	"strings"
	"sync"
	"time"

	"databot/internal/config"
)

// Default URLs if config is empty
var DefaultScripURLs = []string{
	"https://flattrade.s3.ap-south-1.amazonaws.com/scripmaster/Nfo_Index_Derivatives.csv",
	"https://flattrade.s3.ap-south-1.amazonaws.com/scripmaster/NSE_Equity.csv", // For Index Tokens
}

// ScripDetail holds essential instrument information
type ScripDetail struct {
	Exchange      string
	Token         string
	Symbol        string
	TradingSymbol string
	Expiry        string
	Strike        float64
	OptionType    string
}

type ScripLoader struct {
	mu          sync.RWMutex
	OptionMap   map[string]string      // Key: "Symbol|Expiry|Strike|Type" -> Token
	IndexTokens map[string]ScripDetail // Key: "NIFTY" -> ScripDetail
	IsReady     bool
	cfg         *config.Config
}

func NewScripLoader(cfg *config.Config) *ScripLoader {
	return &ScripLoader{
		OptionMap:   make(map[string]string),
		IndexTokens: make(map[string]ScripDetail),
		cfg:         cfg,
	}
}

// Load downloads and parses the CSVs
func (s *ScripLoader) Load() error {
	s.mu.Lock()
	defer s.mu.Unlock()

	urls := s.cfg.MasterScripURLs
	if len(urls) == 0 {
		urls = DefaultScripURLs
	}

	for _, u := range urls {
		log.Printf("Downloading Master Scrip from: %s", u)
		resp, err := http.Get(u)
		if err != nil {
			log.Printf("Failed to download scrip from %s: %v", u, err)
			continue
		}
		defer resp.Body.Close()

		if resp.StatusCode != http.StatusOK {
			log.Printf("Bad status for %s: %s", u, resp.Status)
			continue
		}

		if err := s.parseCSV(resp.Body); err != nil {
			log.Printf("Failed to parse CSV from %s: %v", u, err)
			continue
		}
	}

	s.IsReady = true
	return nil
}

func (s *ScripLoader) parseCSV(r io.Reader) error {
	// Create Debug File (append mode for multiple files)
	if err := os.MkdirAll("data", 0755); err != nil {
		return err
	}
	f, err := os.OpenFile("data/debug_scrip_filtered.csv", os.O_APPEND|os.O_CREATE|os.O_WRONLY, 0644)
	if err != nil {
		return fmt.Errorf("failed to create debug file: %w", err)
	}
	defer f.Close()

	csvWriter := csv.NewWriter(f)
	defer csvWriter.Flush()

	reader := csv.NewReader(r)

	// Read Header
	header, err := reader.Read()
	if err != nil {
		return err
	}

	csvWriter.Write(header)
	log.Printf("Parsing CSV Headers: %v", header)

	// Map columns
	colMap := make(map[string]int)
	for i, h := range header {
		colMap[strings.ToLower(strings.TrimSpace(h))] = i
	}

	// Helper to get col value
	getVal := func(record []string, key string) string {
		if idx, ok := colMap[key]; ok && idx < len(record) {
			return strings.TrimSpace(record[idx])
		}
		return ""
	}

	for {
		record, err := reader.Read()
		if err == io.EOF {
			break
		}
		if err != nil {
			continue
		}

		// Identify fields (try common Noren variations)
		// Exch, Token, Symbol (Underlying), TradingSymbol, Expiry, Strike, OptionType
		exch := getVal(record, "exch")
		if exch == "" {
			exch = getVal(record, "exchange")
		}
		token := getVal(record, "token")
		symbol := getVal(record, "symbol") // Underlying e.g. NIFTY
		tradingSymbol := getVal(record, "tsym")
		if tradingSymbol == "" {
			tradingSymbol = getVal(record, "tradingsymbol")
		}

		expiry := getVal(record, "expiry") // e.g., 25-JAN-2024
		strikeStr := getVal(record, "strike")
		if strikeStr == "" {
			strikeStr = getVal(record, "strikeprice")
		}
		optType := getVal(record, "optt") // CE/PE
		if optType == "" {
			optType = getVal(record, "optiontype")
		}

		// Filter
		// Relaxed filter for Index finding
		isConfigured := s.isConfiguredSymbol(symbol) || s.isConfiguredSymbol(tradingSymbol)

		// Debug logging for NIFTY to help troubleshoot
		if strings.Contains(strings.ToUpper(symbol), "NIFTY") || strings.Contains(strings.ToUpper(tradingSymbol), "NIFTY") {
			if exch == "NSE" {
				log.Printf("DEBUG: Found NIFTY Candidate: Exch=%s Token=%s Sym=%s TSym=%s", exch, token, symbol, tradingSymbol)
			}
		}

		if !isConfigured {
			continue
		}

		csvWriter.Write(record)

		// 1. Store Index Token (e.g. NIFTY index itself)
		// Usually Exch=NSE, Symbol=NIFTY, and it's an Index
		if exch == "NSE" && (optType == "XX" || optType == "") {
			// Heuristic: If Symbol contains "NIFTY", map it!
			// Iterate over configured indices to match
			for _, idx := range s.cfg.InstrumentSettings.Indices {
				// Check for "Nifty 50", "NIFTY", etc.
				if strings.EqualFold(symbol, idx) || strings.EqualFold(tradingSymbol, idx) ||
					(idx == "NIFTY" && strings.Contains(strings.ToUpper(symbol), "NIFTY 50")) ||
					(idx == "NIFTY" && strings.Contains(strings.ToUpper(tradingSymbol), "NIFTY 50")) {

					s.IndexTokens[idx] = ScripDetail{
						Exchange:      exch,
						Token:         token,
						Symbol:        symbol,
						TradingSymbol: tradingSymbol,
					}
					log.Printf("Mapped Index %s -> %s (Match: Sym=%s, TSym=%s)", idx, token, symbol, tradingSymbol)
				}
			}
		}

		// 2. Store Option Token
		if exch == "NFO" {
			strikeVal, _ := strconv.ParseFloat(strikeStr, 64)
			formattedStrike := fmt.Sprintf("%.2f", strikeVal)
			cleanExpiry := parseExpiryDate(expiry)

			// Key: NIFTY|21500.00|CE|2024-01-25
			key := fmt.Sprintf("%s|%s|%s|%s", symbol, formattedStrike, optType, cleanExpiry)
			s.OptionMap[key] = token
		}
	}

	return nil
}

func (s *ScripLoader) isConfiguredSymbol(sym string) bool {
	for _, idx := range s.cfg.InstrumentSettings.Indices {
		if strings.EqualFold(idx, sym) {
			return true
		}
		// Special case for Nifty 50 vs NIFTY
		if idx == "NIFTY" && strings.Contains(strings.ToUpper(sym), "NIFTY 50") {
			return true
		}
	}
	return false
}

func parseExpiryDate(ts string) string {
	// Try parsing "02-JAN-2024" to "2024-01-02"
	// Or "2024-01-25 14:30:00"

	// Format 1: DD-MMM-YYYY (Common Noren)
	t, err := time.Parse("02-Jan-2006", ts)
	if err == nil {
		return t.Format("2006-01-02")
	}

	// Format 2: YYYY-MM-DD
	parts := strings.Split(ts, " ")
	if len(parts) > 0 {
		return parts[0]
	}
	return ts
}

// FindOptionID returns the SecurityID (Token)
func (s *ScripLoader) FindOptionID(symbol string, strike float64, optType string, expiry string) (string, bool) {
	s.mu.RLock()
	defer s.mu.RUnlock()

	// Ensure strike matches format
	key := fmt.Sprintf("%s|%.2f|%s|%s", symbol, strike, optType, expiry)
	id, ok := s.OptionMap[key]
	return id, ok
}

// FindIndexInstrument returns the ScripInstrument for an Index (e.g. NIFTY)
func (s *ScripLoader) FindIndexInstrument(symbol string) (ScripDetail, bool) {
	s.mu.RLock()
	defer s.mu.RUnlock()

	instrument, ok := s.IndexTokens[symbol]
	return instrument, ok
}

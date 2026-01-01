package flattrade

import (
	"context"
	"databot/internal/broker"
	"databot/internal/config"
	"databot/internal/model"
	"encoding/json"
	"fmt"
	"io"
	"log"
	"net/http"
	"strconv"
	"strings"
	"time"

	"github.com/gorilla/websocket"
)

const (
	BaseURL = "https://piconnect.flattrade.in/PiConnectTP"
	WSURL   = "wss://piconnect.flattrade.in/PiConnectWSTP"
)

type FlattradeClient struct {
	cfg        *config.Config
	httpClient *http.Client
	conn       *websocket.Conn
	streamChan chan model.RawMarketData
	doneChan   chan struct{}
}

func NewFlattradeClient(cfg *config.Config) broker.MarketDataProvider {
	return &FlattradeClient{
		cfg: cfg,
		httpClient: &http.Client{
			Timeout: 10 * time.Second,
		},
		streamChan: make(chan model.RawMarketData, 1000),
		doneChan:   make(chan struct{}),
	}
}

func (c *FlattradeClient) ID() string {
	return "flattrade"
}

// Noren Message Structures
type wsRequest struct {
	Type    string `json:"t"`
	UID     string `json:"uid,omitempty"`
	ActID   string `json:"actid,omitempty"`
	Source  string `json:"source,omitempty"`
	Suspend string `json:"susertoken,omitempty"` // For Connect
	Keys    string `json:"k,omitempty"`          // For Subscribe
}

type wsResponse struct {
	Type   string `json:"t"`
	Status string `json:"s"`
	// Add other fields as needed for basic ack
}

type quoteRequest struct {
	UID   string `json:"uid"`
	ActID string `json:"actid"`
	Exch  string `json:"exch"`
	Token string `json:"token"`
}

type quoteResponse struct {
	Status string `json:"stat"`
	LTP    string `json:"lp"`
	Token  string `json:"token"`
	Exch   string `json:"exch"`
}

func (c *FlattradeClient) Connect(ctx context.Context) error {
	log.Println("Connecting to Flattrade WebSocket...")
	conn, _, err := websocket.DefaultDialer.Dial(WSURL, nil)
	if err != nil {
		return fmt.Errorf("ws dial error: %w", err)
	}
	c.conn = conn

	// Authenticate
	authReq := wsRequest{
		Type:    "c",
		UID:     c.cfg.ClientID,
		ActID:   c.cfg.ClientID,
		Source:  "API",
		Suspend: c.cfg.AuthToken,
	}

	if err := c.conn.WriteJSON(authReq); err != nil {
		conn.Close()
		return fmt.Errorf("ws write auth error: %w", err)
	}

	// Wait for Auth Ack
	// We read the first message
	_, msg, err := c.conn.ReadMessage()
	if err != nil {
		conn.Close()
		return fmt.Errorf("ws read auth ack error: %w", err)
	}

	// Simple check for "ck" and "OK"
	// {"t":"ck", "s":"OK", ...}
	var resp wsResponse
	if err := json.Unmarshal(msg, &resp); err != nil {
		conn.Close()
		return fmt.Errorf("ws auth resp parse error: %w", err)
	}

	if resp.Type == "ck" && resp.Status == "OK" {
		log.Println("Flattrade WebSocket Authenticated Successfully.")
	} else {
		// Log but assume it might be okay or return error?
		// Strict check:
		if resp.Status != "OK" {
			conn.Close()
			return fmt.Errorf("ws auth failed: %s", string(msg))
		}
	}

	// Start Pump
	go c.readPump()

	return nil
}

func (c *FlattradeClient) GetLTP(ctx context.Context, instruments []model.Subscription) (map[string]float64, error) {
	results := make(map[string]float64)

	for _, ins := range instruments {
		// Prepare Request Body
		// Prepare Request Body
		jDataMap := map[string]string{
			"uid":   c.cfg.ClientID,
			"exch":  ins.Exchange,
			"token": ins.ID,
		}
		jDataBytes, _ := json.Marshal(jDataMap)

		// Manually construct the body string WITHOUT URL encoding the JSON
		// This matches the user's curl example: --data 'jData={...}&jKey=...'
		bodyStr := "jData=" + string(jDataBytes) + "&jKey=" + c.cfg.AuthToken

		req, err := http.NewRequestWithContext(ctx, "POST", BaseURL+"/GetQuotes", strings.NewReader(bodyStr))
		if err != nil {
			return nil, err
		}
		// User specified application/json, although body is form-like
		req.Header.Set("Content-Type", "application/json")

		// Execute
		resp, err := c.httpClient.Do(req)
		if err != nil {
			log.Printf("GetLTP Error for %s: %v", ins.Symbol, err)
			continue
		}
		defer resp.Body.Close()

		if resp.StatusCode != 200 {
			log.Printf("GetLTP Bad Status for %s: %d", ins.Symbol, resp.StatusCode)
			// Read body to debug
			body, _ := io.ReadAll(resp.Body)
			log.Printf("Error Body: %s", string(body))
			continue
		}

		var qResp quoteResponse
		// Read body twice if needed for debugging? No, just decode.
		// Flattrade returns JSON
		if err := json.NewDecoder(resp.Body).Decode(&qResp); err != nil {
			log.Printf("GetLTP Decode Error for %s: %v", ins.Symbol, err)
			continue
		}

		if strings.ToLower(qResp.Status) == "ok" {
			// Parse LTP
			flt, _ := strconv.ParseFloat(qResp.LTP, 64)
			results[ins.ID] = flt
			log.Printf("Fetched LTP for %s (%s): %.2f", ins.Symbol, ins.ID, flt)
		} else {
			log.Printf("GetLTP Failed Status for %s: %v", ins.Symbol, qResp)
		}
	}

	return results, nil
}

func (c *FlattradeClient) Subscribe(subscriptions []model.Subscription) error {
	if c.conn == nil {
		return fmt.Errorf("not connected")
	}

	// Group tokens: "Exch|Token"
	var keys []string
	for _, s := range subscriptions {
		// Assuming s.Exchange is like "NSE" or "NFO"
		// Flattrade expects "NSE|26000"
		keys = append(keys, fmt.Sprintf("%s|%s", s.Exchange, s.ID))
	}

	// Join with '#'
	kStr := strings.Join(keys, "#")

	req := wsRequest{
		Type: "t", // Touchline
		Keys: kStr,
	}

	return c.conn.WriteJSON(req)
}

func (c *FlattradeClient) readPump() {
	defer func() {
		close(c.streamChan)
		if c.conn != nil {
			c.conn.Close()
		}
	}()

	for {
		select {
		case <-c.doneChan:
			return
		default:
			_, message, err := c.conn.ReadMessage()
			if err != nil {
				log.Printf("WS Read Error: %v", err)
				return
			}

			// Noren Sends JSON.
			// We wrap it in RawMarketData
			// Optional: Parse to extract Symbol/BrokerID if we want enriched data

			// Attempt to extract useful info (Token/LTP) for debug?
			// Just store Raw for now as per requirement

			data := model.RawMarketData{
				Timestamp: time.Now(),
				BrokerID:  "flattrade",
				Payload:   message, // JSON bytes
			}

			c.streamChan <- data
		}
	}
}

func (c *FlattradeClient) StreamRaw() <-chan model.RawMarketData {
	return c.streamChan
}

func (c *FlattradeClient) Close() error {
	close(c.doneChan)
	if c.conn != nil {
		return c.conn.Close()
	}
	return nil
}

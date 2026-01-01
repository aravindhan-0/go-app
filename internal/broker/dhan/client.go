package dhan

import (
	"bytes"
	"context"
	"databot/internal/broker"
	"databot/internal/config"
	"databot/internal/model"
	"encoding/json"
	"fmt"
	"io"
	"log"
	"net/http"
	"net/url"
	"time"

	"github.com/gorilla/websocket"
)

const (
	BaseURL = "https://api.dhan.co/v2"
	WSURL   = "wss://api-feed.dhan.co"
)

type DhanClient struct {
	cfg        *config.Config
	httpClient *http.Client
	conn       *websocket.Conn
	streamChan chan model.RawMarketData
	doneChan   chan struct{}
}

// NewDhanClient creates a new instance of DhanClient
func NewDhanClient(cfg *config.Config) broker.MarketDataProvider {
	return &DhanClient{
		cfg: cfg,
		httpClient: &http.Client{
			Timeout: 10 * time.Second,
		},
		streamChan: make(chan model.RawMarketData, 1000),
		doneChan:   make(chan struct{}),
	}
}

func (c *DhanClient) ID() string {
	return "dhan"
}

type ltpRequest struct {
	IDX_I []string `json:"IDX_I,omitempty"`
}

type ltpResponse struct {
	Status string                              `json:"status"`
	Data   map[string]map[string]ltpDataDetail `json:"data"`
}

type ltpDataDetail struct {
	LastPrice float64 `json:"last_price"`
}

func (c *DhanClient) GetLTP(ctx context.Context, instruments []model.Subscription) (map[string]float64, error) {
	// Group IDs by Exchange Segment (simplified for IDX_I for now)
	reqBody := ltpRequest{
		IDX_I: make([]string, 0),
	}

	for _, sub := range instruments {
		if sub.Exchange == "IDX_I" {
			reqBody.IDX_I = append(reqBody.IDX_I, sub.ID)
		}
	}

	jsonData, err := json.Marshal(reqBody)
	if err != nil {
		return nil, err
	}

	req, err := http.NewRequestWithContext(ctx, "POST", BaseURL+"/marketfeed/ltp", bytes.NewBuffer(jsonData))
	if err != nil {
		return nil, err
	}

	req.Header.Set("access-token", c.cfg.AuthToken)
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Accept", "application/json")

	resp, err := c.httpClient.Do(req)
	if err != nil {
		return nil, err
	}
	defer resp.Body.Close()

	if resp.StatusCode != http.StatusOK {
		body, _ := io.ReadAll(resp.Body)
		return nil, fmt.Errorf("dhan api error: %d - %s", resp.StatusCode, string(body))
	}

	var result ltpResponse
	if err := json.NewDecoder(resp.Body).Decode(&result); err != nil {
		return nil, err
	}

	prices := make(map[string]float64)
	if result.Data["IDX_I"] != nil {
		for id, details := range result.Data["IDX_I"] {
			prices[id] = details.LastPrice
		}
	}

	return prices, nil
}

func (c *DhanClient) Connect(ctx context.Context) error {
	u, err := url.Parse(WSURL)
	if err != nil {
		return err
	}

	q := u.Query()
	q.Set("version", "2")
	q.Set("token", c.cfg.AuthToken)
	q.Set("clientId", c.cfg.ClientID)
	q.Set("authType", "2")
	u.RawQuery = q.Encode()

	conn, _, err := websocket.DefaultDialer.Dial(u.String(), nil)
	if err != nil {
		return fmt.Errorf("failed to connect to dhan ws: %w", err)
	}

	c.conn = conn

	// Start read pump
	go c.readPump()

	return nil
}

func (c *DhanClient) readPump() {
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
			// ReadMessage blocks
			_, message, err := c.conn.ReadMessage()
			if err != nil {
				log.Printf("read error: %v", err)
				return // simplified reconnection logic for MVP: just exit
			}

			// Process Message
			// Dhan sends binary packets.
			// We wrap it in RawMarketData and send it downstream.

			// We might want to peek at the header to extract Symbol or Type?
			// The Requirement was "store without converting", but "BrokerID" and "Symbol" are fields in RawMarketData.
			// Getting Symbol from binary packet requires parsing.
			// For MVP "Raw Storage", maybe we just store the payload and map it later?
			// But RawMarketData struct has "Symbol".
			// If we don't parse, we can't fill "Symbol".
			// Let's leave Symbol empty or try to parse if easy.
			// Header (8 bytes): [FeedResponseCode(1), MsgLen(2), ExchSeg(1), SecurityID(4)]

			// Let's extract SecurityID to at least have some identifier
			var symbolIdentifier string
			if len(message) >= 8 {
				// Little Endian parsing for ID (bytes 4-7)
				// securityID := binary.LittleEndian.Uint32(message[4:8])
				// symbolIdentifier = fmt.Sprintf("%d", securityID)

				// actually, let's keep it raw as requested mostly.
				// I will leave symbolIdentifier empty to save processing time as per "Raw storage" goal.
			}

			data := model.RawMarketData{
				Timestamp: time.Now(),
				BrokerID:  "dhan",
				Symbol:    symbolIdentifier,
				Payload:   message,
			}

			c.streamChan <- data
		}
	}
}

// Subscription Payloads
type subscriptionRequest struct {
	RequestCode     int            `json:"RequestCode"`
	InstrumentCount int            `json:"InstrumentCount"`
	InstrumentList  []instrumentID `json:"InstrumentList"`
}

type instrumentID struct {
	ExchangeSegment string `json:"ExchangeSegment"`
	SecurityId      string `json:"SecurityId"`
}

func (c *DhanClient) Subscribe(subscriptions []model.Subscription) error {
	if c.conn == nil {
		return fmt.Errorf("not connected")
	}

	// Group subscriptions by Level (RequestCode)
	// Map: Level -> []instrumentID
	subsFunc := func(code int, list []model.Subscription) error {
		// Bulk into chunks of 100
		chunkSize := 100
		for i := 0; i < len(list); i += chunkSize {
			end := i + chunkSize
			if end > len(list) {
				end = len(list)
			}
			chunk := list[i:end]

			req := subscriptionRequest{
				RequestCode:     code,
				InstrumentCount: len(chunk),
				InstrumentList:  make([]instrumentID, len(chunk)),
			}

			for j, item := range chunk {
				req.InstrumentList[j] = instrumentID{
					ExchangeSegment: item.Exchange,
					SecurityId:      item.ID,
				}
			}

			if err := c.conn.WriteJSON(req); err != nil {
				return err
			}
		}
		return nil
	}

	// Separate by Desired Level/Code
	// L1 = 15, L2 = 17, Full = 21
	l1List := []model.Subscription{}
	l2List := []model.Subscription{}
	fullList := []model.Subscription{}

	for _, s := range subscriptions {
		switch s.Level {
		case "L1":
			l1List = append(l1List, s)
		case "L2":
			l2List = append(l2List, s)
		case "FULL":
			fullList = append(fullList, s)
		default:
			// Default to L1 or skip?
			l1List = append(l1List, s)
		}
	}

	if len(l1List) > 0 {
		if err := subsFunc(15, l1List); err != nil {
			return err
		}
	}
	if len(l2List) > 0 {
		if err := subsFunc(17, l2List); err != nil {
			return err
		}
	}
	if len(fullList) > 0 {
		if err := subsFunc(21, fullList); err != nil {
			return err
		}
	}

	return nil
}

func (c *DhanClient) StreamRaw() <-chan model.RawMarketData {
	return c.streamChan
}

func (c *DhanClient) Close() error {
	close(c.doneChan)
	if c.conn != nil {
		return c.conn.Close()
	}
	return nil
}

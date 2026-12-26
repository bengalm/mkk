package okx

import (
	"bytes"
	"encoding/json"
	"fmt"
	"io"
	"math"
	"net/http"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/bengalm/mkk/pkg/exchange"
	"github.com/gorilla/websocket"
	"github.com/rs/zerolog/log"
)

const (
	baseURLLive    = "https://www.okx.com"
	baseURLTestnet = "https://www.okx.com" // demo uses same URL with header
)

// Config holds OKX-specific configuration.
type Config struct {
	APIKey     string
	SecretKey  string
	Passphrase string
	Testnet    bool
}

// OKXExchange implements exchange.Exchange for OKX.
type OKXExchange struct {
	config      Config
	httpClient  *http.Client
	wsPublic    *wsStream              // tickers, order books
	wsBusiness  *wsStream              // candles (OKX only serves them here)
	wsPrivConn  *websocket.Conn        // private WS
	closeOnce   sync.Once
	wsPrivMu      sync.Mutex
	simulated     string                 // "1" for demo trading
	orderHandlers   []func(exchange.Trade)            // private WS order fill handlers
	orderMu         sync.Mutex                         // protects orderHandlers + dispatchedOrders
	dispatchedOrders map[string]bool                   // dedup: orderID → dispatched
	dispatchedBefore map[string]bool                   // the previous 1000, see dispatchFill
	wsDone          chan struct{}                       // signal to stop WS read loops
	// Fill reconciliation
	reconcileMu     sync.Mutex
	lastReconcileTS int64 // unix seconds of last successful reconciliation

	instMu sync.Mutex
	insts  map[string]exchange.Instrument // live USDT-margined swaps
	instAt time.Time
}

// New creates a new OKX exchange client.
func New(cfg Config) (*OKXExchange, error) {
	if err := ValidateAPIKey(cfg.APIKey, cfg.SecretKey, cfg.Passphrase); err != nil {
		return nil, fmt.Errorf("validate OKX credentials: %w", err)
	}
	done := make(chan struct{})
	return &OKXExchange{
		config:     cfg,
		httpClient: &http.Client{
			Timeout: 10 * time.Second,
		},
		simulated: func() string {
			if cfg.Testnet {
				return "1"
			}
			return "0"
		}(),
		wsPublic:          newWSStream("public", wsURL(cfg.Testnet, "public"), done),
		wsBusiness:        newWSStream("business", wsURL(cfg.Testnet, "business"), done),
		dispatchedOrders:  make(map[string]bool),
		wsDone:            done,
	}, nil
}

// OKXResponse is the standard OKX API response wrapper.
type OKXResponse struct {
	Code string          `json:"code"`
	Msg  string          `json:"msg"`
	Data json.RawMessage `json:"data"`
}

// request makes a signed HTTP request to OKX and returns the data array.
func (o *OKXExchange) request(method, path string, body interface{}) (json.RawMessage, error) {
	resp, err := o.do(method, path, body)
	if err != nil {
		return nil, err
	}
	if resp.Code != "0" {
		return nil, resp.err()
	}
	return resp.Data, nil
}

// err describes a failed response, including the per-item reason when OKX
// only reports a generic "All operations failed" at the top level.
func (r *OKXResponse) err() error {
	var items []struct {
		SCode string `json:"sCode"`
		SMsg  string `json:"sMsg"`
	}
	if json.Unmarshal(r.Data, &items) == nil && len(items) > 0 && items[0].SCode != "" {
		return fmt.Errorf("OKX error: code=%s msg=%s (sCode=%s sMsg=%s)", r.Code, r.Msg, items[0].SCode, items[0].SMsg)
	}
	return fmt.Errorf("OKX error: code=%s msg=%s", r.Code, r.Msg)
}

// do sends a signed request and decodes the envelope without judging its code.
func (o *OKXExchange) do(method, path string, body interface{}) (*OKXResponse, error) {
	var bodyBytes []byte
	var err error
	if body != nil {
		bodyBytes, err = json.Marshal(body)
		if err != nil {
			return nil, fmt.Errorf("marshal body: %w", err)
		}
	}

	bodyStr := string(bodyBytes)
	timestamp := ISOTimestamp()
	signature := Sign(timestamp, method, path, bodyStr, o.config.SecretKey)

	req, err := http.NewRequest(method, baseURLLive+path, bytes.NewReader(bodyBytes))
	if err != nil {
		return nil, fmt.Errorf("create request: %w", err)
	}

	req.Header = BuildHeaders(o.config.APIKey, o.config.Passphrase, signature, timestamp)
	if o.config.Testnet {
		req.Header.Set("x-simulated-trading", "1")
	}

	resp, err := o.httpClient.Do(req)
	if err != nil {
		return nil, fmt.Errorf("http request: %w", err)
	}
	defer resp.Body.Close()

	data, err := io.ReadAll(resp.Body)
	if err != nil {
		return nil, fmt.Errorf("read response: %w", err)
	}

	var okxResp OKXResponse
	if err := json.Unmarshal(data, &okxResp); err != nil {
		return nil, fmt.Errorf("parse response: %w (body: %s)", err, string(data))
	}

	return &okxResp, nil
}

// GetTicker fetches current ticker for a pair.
func (o *OKXExchange) GetTicker(pair string) (*exchange.Ticker, error) {
	instID := convertPair(pair)
	data, err := o.request("GET", "/api/v5/market/ticker?instId="+instID, nil)
	if err != nil {
		return nil, err
	}

	var tickers []struct {
		InstID  string `json:"instId"`
		BidPx   string `json:"bidPx"`
		AskPx   string `json:"askPx"`
		Last    string `json:"last"`
		High24h string `json:"high24h"`
		Low24h  string `json:"low24h"`
		Vol24h  string `json:"vol24h"`
		TS      string `json:"ts"`
	}
	if err := json.Unmarshal(data, &tickers); err != nil {
		return nil, fmt.Errorf("parse ticker: %w", err)
	}
	if len(tickers) == 0 {
		return nil, fmt.Errorf("no ticker data for %s", pair)
	}

	t := tickers[0]
	ts, _ := strconv.ParseInt(t.TS, 10, 64)
	return &exchange.Ticker{
		Pair:      pair,
		Bid:       parseFloat(t.BidPx),
		Ask:       parseFloat(t.AskPx),
		Last:      parseFloat(t.Last),
		High24h:   parseFloat(t.High24h),
		Low24h:    parseFloat(t.Low24h),
		Volume24h: parseFloat(t.Vol24h),
		Timestamp: time.UnixMilli(ts),
	}, nil
}

// GetCandles fetches OHLCV candle data.
func (o *OKXExchange) GetCandles(req exchange.CandleRequest) ([]exchange.Candle, error) {
	instID := convertPair(req.Pair)
	bar := normalizeBar(req.Timeframe)
	path := fmt.Sprintf("/api/v5/market/candles?instId=%s&bar=%s", instID, bar)
	if req.Limit > 0 {
		path += fmt.Sprintf("&limit=%d", req.Limit)
	}

	data, err := o.request("GET", path, nil)
	if err != nil {
		return nil, err
	}

	// OKX returns candles as arrays: [ts, o, h, l, c, vol, ...]
	var rawCandles [][]interface{}
	if err := json.Unmarshal(data, &rawCandles); err != nil {
		return nil, fmt.Errorf("parse candles: %w", err)
	}

	candles := make([]exchange.Candle, 0, len(rawCandles))
	for _, rc := range rawCandles {
		if len(rc) < 6 {
			continue
		}
		ts, _ := strconv.ParseInt(fmt.Sprintf("%v", rc[0]), 10, 64)
		candles = append(candles, exchange.Candle{
			Pair:      req.Pair,
			Timestamp: time.UnixMilli(ts),
			Open:      parseFloat(fmt.Sprintf("%v", rc[1])),
			High:      parseFloat(fmt.Sprintf("%v", rc[2])),
			Low:       parseFloat(fmt.Sprintf("%v", rc[3])),
			Close:     parseFloat(fmt.Sprintf("%v", rc[4])),
			Volume:    parseFloat(fmt.Sprintf("%v", rc[5])),
			Timeframe: req.Timeframe,
		})
	}

	// OKX returns candles newest-first; reverse to oldest-first for indicators
	for i, j := 0, len(candles)-1; i < j; i, j = i+1, j-1 {
		candles[i], candles[j] = candles[j], candles[i]
	}

	return candles, nil
}

// FundingRate returns the current funding rate of a swap; 0.0001 = 0.01%, positive
// when longs pay.
func (o *OKXExchange) FundingRate(pair string) (float64, error) {
	data, err := o.request("GET", "/api/v5/public/funding-rate?instId="+convertPair(pair), nil)
	if err != nil {
		return 0, err
	}
	var rows []struct {
		FundingRate string `json:"fundingRate"`
	}
	if err := json.Unmarshal(data, &rows); err != nil {
		return 0, fmt.Errorf("parse funding rate: %w", err)
	}
	if len(rows) == 0 {
		return 0, fmt.Errorf("no funding rate for %s", pair)
	}
	rate, err := strconv.ParseFloat(rows[0].FundingRate, 64)
	if err != nil {
		return 0, fmt.Errorf("parse funding rate: %w", err)
	}
	return rate, nil
}

// GetOrderBook fetches the order book.
func (o *OKXExchange) GetOrderBook(pair string, depth int) (*exchange.OrderBook, error) {
	instID := convertPair(pair)
	if depth <= 0 {
		depth = 20
	}
	path := fmt.Sprintf("/api/v5/market/books?instId=%s&sz=%d", instID, depth)

	data, err := o.request("GET", path, nil)
	if err != nil {
		return nil, err
	}

	var books []struct {
		Asks [][]string `json:"asks"`
		Bids [][]string `json:"bids"`
		TS   string     `json:"ts"`
	}
	if err := json.Unmarshal(data, &books); err != nil {
		return nil, fmt.Errorf("parse orderbook: %w", err)
	}
	if len(books) == 0 {
		return nil, fmt.Errorf("no orderbook data for %s", pair)
	}

	b := books[0]
	ob := &exchange.OrderBook{Pair: pair}
	for _, ask := range b.Asks {
		if len(ask) >= 2 {
			ob.Asks = append(ob.Asks, exchange.PriceLevel{
				Price:  parseFloat(ask[0]),
				Amount: parseFloat(ask[1]),
			})
		}
	}
	for _, bid := range b.Bids {
		if len(bid) >= 2 {
			ob.Bids = append(ob.Bids, exchange.PriceLevel{
				Price:  parseFloat(bid[0]),
				Amount: parseFloat(bid[1]),
			})
		}
	}
	ts, _ := strconv.ParseInt(b.TS, 10, 64)
	ob.Timestamp = time.UnixMilli(ts)
	return ob, nil
}

const instrumentTTL = 6 * time.Hour

// GetInstrument returns the price and size rules of a pair.
func (o *OKXExchange) GetInstrument(pair string) (exchange.Instrument, error) {
	instID := convertPair(pair)
	if strings.HasSuffix(instID, "-USDT-SWAP") {
		all, err := o.Swaps()
		if err != nil {
			return exchange.Instrument{}, err
		}
		if inst, ok := all[instID]; ok {
			return inst, nil
		}
		return exchange.Instrument{}, fmt.Errorf("instrument %s is not tradable", instID)
	}
	instType := "SPOT"
	if strings.HasSuffix(instID, "-SWAP") {
		instType = "SWAP"
	} else if strings.Count(instID, "-") > 1 {
		instType = "FUTURES"
	}
	found, err := o.fetchInstruments("instType=" + instType + "&instId=" + instID)
	if err != nil {
		return exchange.Instrument{}, err
	}
	if inst, ok := found[instID]; ok {
		return inst, nil
	}
	return exchange.Instrument{}, fmt.Errorf("instrument %s is not tradable", instID)
}

// Swaps returns all live USDT-margined perpetual swaps by pair. The map is
// shared: callers must not change it.
func (o *OKXExchange) Swaps() (map[string]exchange.Instrument, error) {
	o.instMu.Lock()
	defer o.instMu.Unlock()
	if o.insts != nil && time.Since(o.instAt) < instrumentTTL {
		return o.insts, nil
	}
	all, err := o.fetchInstruments("instType=SWAP")
	if err != nil {
		if o.insts != nil {
			return o.insts, nil // rules rarely change, stale beats none
		}
		return nil, err
	}
	for id := range all {
		if !strings.HasSuffix(id, "-USDT-SWAP") {
			delete(all, id)
		}
	}
	o.insts, o.instAt = all, time.Now()
	return all, nil
}

func (o *OKXExchange) fetchInstruments(query string) (map[string]exchange.Instrument, error) {
	data, err := o.request("GET", "/api/v5/public/instruments?"+query, nil)
	if err != nil {
		return nil, fmt.Errorf("get instruments: %w", err)
	}
	var rows []struct {
		InstID string `json:"instId"`
		TickSz string `json:"tickSz"`
		LotSz  string `json:"lotSz"`
		MinSz  string `json:"minSz"`
		CtVal  string `json:"ctVal"`
		CtMult string `json:"ctMult"`
		Lever  string `json:"lever"`
		State  string `json:"state"`
	}
	if err := json.Unmarshal(data, &rows); err != nil {
		return nil, fmt.Errorf("parse instruments: %w", err)
	}
	out := make(map[string]exchange.Instrument, len(rows))
	for _, r := range rows {
		if r.State != "live" {
			continue
		}
		inst := exchange.Instrument{
			Pair: r.InstID, TickSize: parseFloat(r.TickSz), LotSize: parseFloat(r.LotSz),
			MinSize: parseFloat(r.MinSz), CtVal: 1, MaxLeverage: parseInt(r.Lever),
		}
		if v := parseFloat(r.CtVal); v > 0 {
			inst.CtVal = v
			if m := parseFloat(r.CtMult); m > 0 {
				inst.CtVal *= m
			}
		}
		if inst.TickSize <= 0 || inst.LotSize <= 0 || inst.MinSize <= 0 {
			continue
		}
		out[r.InstID] = inst
	}
	return out, nil
}

// Unsubscribe drops the ticker and candle feeds of a pair.
func (o *OKXExchange) Unsubscribe(pair, timeframe string) {
	o.wsPublic.unsubscribe("tickers", convertPair(pair))
	o.wsBusiness.unsubscribe("candle"+normalizeBar(timeframe), convertPair(pair))
}

// GetBalance fetches account balances.
func (o *OKXExchange) GetBalance(currencies ...string) ([]exchange.Balance, error) {
	data, err := o.request("GET", "/api/v5/account/balance", nil)
	if err != nil {
		return nil, err
	}

	var resp []struct {
		Details []struct {
			Ccy     string `json:"ccy"`
			AvailBal string `json:"availBal"`
			Frozen   string `json:"frozen"`
			Eq       string `json:"eq"`
		} `json:"details"`
	}
	if err := json.Unmarshal(data, &resp); err != nil {
		return nil, fmt.Errorf("parse balance: %w", err)
	}

	balances := make([]exchange.Balance, 0)
	for _, r := range resp {
		for _, d := range r.Details {
			if len(currencies) > 0 && !contains(currencies, d.Ccy) {
				continue
			}
			avail := parseFloat(d.AvailBal)
			frozen := parseFloat(d.Frozen)
			if avail == 0 && frozen == 0 {
				continue
			}
			balances = append(balances, exchange.Balance{
				Currency:  d.Ccy,
				Available: avail,
				Frozen:    frozen,
				Total:     parseFloat(d.Eq),
			})
		}
	}
	return balances, nil
}

// GetPositions fetches open positions.
func (o *OKXExchange) GetPositions(pairs ...string) ([]exchange.Position, error) {
	path := "/api/v5/account/positions"
	if len(pairs) > 0 {
		instIDs := make([]string, len(pairs))
		for i, p := range pairs {
			instIDs[i] = convertPair(p)
		}
		path += "?instId=" + instIDs[0]
	}

	data, err := o.request("GET", path, nil)
	if err != nil {
		return nil, err
	}

	var positions []struct {
		InstID  string `json:"instId"`
		PosSide string `json:"posSide"`
		Pos     string `json:"pos"`
		AvgPx   string `json:"avgPx"`
		MarkPx  string `json:"markPx"`
		Upl     string `json:"upl"`
		Lever   string `json:"lever"`
		Margin  string `json:"margin"`
		CTime   string `json:"cTime"`
	}
	if err := json.Unmarshal(data, &positions); err != nil {
		return nil, fmt.Errorf("parse positions: %w", err)
	}

	result := make([]exchange.Position, 0, len(positions))
	for _, p := range positions {
		size := parseFloat(p.Pos)
		if size == 0 {
			continue
		}
		side := exchange.Buy
		// Net mode: posSide="net", negative size = short position
		// Hedge mode: posSide="long"/"short"
		if p.PosSide == "short" || (p.PosSide == "net" && size < 0) {
			side = exchange.Sell
			size = math.Abs(size) // normalize to positive
		}
		ct, _ := strconv.ParseInt(p.CTime, 10, 64)
		result = append(result, exchange.Position{
			Pair:          convertInstID(p.InstID),
			Side:          side,
			Size:          size,
			EntryPrice:    parseFloat(p.AvgPx),
			MarkPrice:     parseFloat(p.MarkPx),
			UnrealizedPnL: parseFloat(p.Upl),
			Leverage:      parseInt(p.Lever),
			Margin:        parseFloat(p.Margin),
			Timestamp:     time.UnixMilli(ct),
		})
	}
	return result, nil
}

// SetLeverage sets leverage for a swap instrument (isolated mode).
// It accepts a pair name (e.g. "SOL-USDT-SWAP") and converts it internally.
func (o *OKXExchange) SetLeverage(pair string, lever int, mgnMode string) error {
	instID := convertPair(pair)
	if mgnMode == "" {
		mgnMode = "isolated"
	}
	body := map[string]interface{}{
		"instId":  instID,
		"lever":   fmt.Sprintf("%d", lever),
		"mgnMode": mgnMode,
	}
	_, err := o.request("POST", "/api/v5/account/set-leverage", body)
	return err
}

// PlaceAlgoOrder places an algo order (stop-loss, take-profit, oco, etc).
func (o *OKXExchange) PlaceAlgoOrder(params map[string]interface{}) (string, error) {
	data, err := o.request("POST", "/api/v5/trade/order-algo", params)
	if err != nil {
		return "", err
	}
	var result []struct {
		AlgoID string `json:"algoId"`
		SCode  string `json:"sCode"`
		SMsg   string `json:"sMsg"`
	}
	if err := json.Unmarshal(data, &result); err != nil {
		return "", fmt.Errorf("parse algo order response: %w", err)
	}
	if len(result) == 0 {
		return "", fmt.Errorf("empty algo order response")
	}
	if result[0].SCode != "0" {
		return "", fmt.Errorf("algo order rejected: %s", result[0].SMsg)
	}
	return result[0].AlgoID, nil
}

// stopIDPrefix marks stop-losses placed by the bot. Others are left alone.
const stopIDPrefix = "mkksl"

// SetStopLoss replaces the bot's stop-loss for pair with one that closes the
// whole position (Buy = long) at market once the last price reaches trigger.
// It lives on the exchange and works while the bot is down. Net mode only.
func (o *OKXExchange) SetStopLoss(pair string, position exchange.OrderSide, trigger float64) error {
	// OKX accepts one full-close stop per position, so the old one goes first
	if err := o.ClearStopLoss(pair); err != nil {
		return err
	}
	side := exchange.Sell
	if position == exchange.Sell {
		side = exchange.Buy
	}
	_, err := o.PlaceAlgoOrder(map[string]interface{}{
		"instId":          convertPair(pair),
		"tdMode":          "isolated",
		"side":            string(side),
		"posSide":         "net",
		"ordType":         "conditional",
		"closeFraction":   "1", // the entire position, whatever its size by then
		"reduceOnly":      true,
		"slTriggerPx":     strconv.FormatFloat(trigger, 'f', -1, 64),
		"slTriggerPxType": "last",
		"slOrdPx":         "-1", // market
		"algoClOrdId":     stopIDPrefix + strconv.FormatInt(time.Now().UnixNano(), 36),
	})
	return err
}

// ClearStopLoss cancels the stop-losses placed by SetStopLoss.
func (o *OKXExchange) ClearStopLoss(pair string) error {
	instID := convertPair(pair)
	data, err := o.request("GET", "/api/v5/trade/orders-algo-pending?ordType=conditional&instId="+instID, nil)
	if err != nil {
		return fmt.Errorf("list stop-losses: %w", err)
	}
	var pending []struct {
		AlgoID      string `json:"algoId"`
		AlgoClOrdID string `json:"algoClOrdId"`
	}
	if err := json.Unmarshal(data, &pending); err != nil {
		return fmt.Errorf("parse stop-losses: %w", err)
	}
	for _, a := range pending {
		if !strings.HasPrefix(a.AlgoClOrdID, stopIDPrefix) {
			continue
		}
		body := []map[string]string{{"algoId": a.AlgoID, "instId": instID}}
		if _, err := o.request("POST", "/api/v5/trade/cancel-algos", body); err != nil {
			return fmt.Errorf("cancel stop-loss: %w", err)
		}
	}
	return nil
}

// PlaceOrder places a new order.
func (o *OKXExchange) PlaceOrder(req exchange.OrderRequest) (*exchange.Order, error) {
	instID := convertPair(req.Pair)
	side := string(req.Side)
	if side == "buy" {
		side = "buy"
	}
	_ordType := string(req.Type)

	tdMode := "cross"
	posSide := "net"
	if req.TdMode != "" {
		tdMode = req.TdMode
	} else if strings.HasSuffix(instID, "-SWAP") || strings.HasSuffix(instID, "-FUTURES") {
		tdMode = "isolated"
	}
	if req.PosSide != "" {
		posSide = req.PosSide
	}

	body := map[string]interface{}{
		"instId":  instID,
		"tdMode":  tdMode,
		"side":    side,
		"ordType": _ordType,
		"sz":      fmt.Sprintf("%.8f", req.Amount),
		"posSide": posSide,
	}
	if req.Price > 0 {
		body["px"] = fmt.Sprintf("%.8f", req.Price)
	}
	if req.ClientID != "" {
		body["clOrdId"] = req.ClientID
	}
	if req.ReduceOnly {
		body["reduceOnly"] = true
	}

	data, err := o.request("POST", "/api/v5/trade/order", body)
	if err != nil {
		return nil, err
	}

	var result []struct {
		OrdID   string `json:"ordId"`
		ClOrdID string `json:"clOrdId"`
		SCode   string `json:"sCode"`
		SMsg    string `json:"sMsg"`
	}
	if err := json.Unmarshal(data, &result); err != nil {
		return nil, fmt.Errorf("parse order response: %w", err)
	}
	if len(result) == 0 {
		return nil, fmt.Errorf("empty order response")
	}
	r := result[0]
	if r.SCode != "0" {
		return nil, fmt.Errorf("order rejected: %s", r.SMsg)
	}

	return &exchange.Order{
		ID:       r.OrdID,
		ClientID: r.ClOrdID,
		Pair:     req.Pair,
		Side:     req.Side,
		Type:     req.Type,
		Price:    req.Price,
		Amount:   req.Amount,
		Status:   exchange.StatusNew,
	}, nil
}

// maxBatchOrders is OKX's per-request limit for batch-orders.
const maxBatchOrders = 20

// BatchPlaceOrders places orders in chunks of maxBatchOrders. Individually
// rejected orders are logged and omitted. If a chunk fails as a whole, the
// orders already placed are returned together with the error.
func (o *OKXExchange) BatchPlaceOrders(reqs []exchange.OrderRequest) ([]*exchange.Order, error) {
	if len(reqs) == 0 {
		return nil, nil
	}
	out := make([]*exchange.Order, 0, len(reqs))
	for start := 0; start < len(reqs); start += maxBatchOrders {
		end := start + maxBatchOrders
		if end > len(reqs) {
			end = len(reqs)
		}
		placed, err := o.placeBatch(reqs[start:end])
		out = append(out, placed...)
		if err != nil {
			return out, err
		}
	}
	return out, nil
}

func (o *OKXExchange) placeBatch(reqs []exchange.OrderRequest) ([]*exchange.Order, error) {
	orders := make([]map[string]interface{}, 0, len(reqs))
	for _, req := range reqs {
		instID := convertPair(req.Pair)
		tdMode := "cross"
		posSide := "net"
		if req.TdMode != "" {
			tdMode = req.TdMode
		} else if strings.HasSuffix(instID, "-SWAP") || strings.HasSuffix(instID, "-FUTURES") {
			tdMode = "isolated"
		}
		if req.PosSide != "" {
			posSide = req.PosSide
		}
		item := map[string]interface{}{
			"instId":  instID,
			"tdMode":  tdMode,
			"side":    string(req.Side),
			"ordType": string(req.Type),
			"sz":      fmt.Sprintf("%.8f", req.Amount),
			"posSide": posSide,
		}
		if req.Price > 0 {
			item["px"] = fmt.Sprintf("%.8f", req.Price)
		}
		if req.ClientID != "" {
			item["clOrdId"] = req.ClientID
		}
		if req.ReduceOnly {
			item["reduceOnly"] = true
		}
		orders = append(orders, item)
	}

	resp, err := o.do("POST", "/api/v5/trade/batch-orders", orders)
	if err != nil {
		return nil, fmt.Errorf("batch order failed: %w", err)
	}

	var results []struct {
		OrdID   string `json:"ordId"`
		ClOrdID string `json:"clOrdId"`
		SCode   string `json:"sCode"`
		SMsg    string `json:"sMsg"`
	}
	if err := json.Unmarshal(resp.Data, &results); err != nil {
		return nil, fmt.Errorf("parse batch response: code=%s msg=%s: %w", resp.Code, resp.Msg, err)
	}
	// A non-zero code with per-order results means some or all were rejected.
	// The accepted ones are live, so they must be reported, not dropped.
	if resp.Code != "0" && len(results) != len(reqs) {
		return nil, fmt.Errorf("batch order failed: %w", resp.err())
	}

	out := make([]*exchange.Order, 0, len(results))
	for i, r := range results {
		if r.SCode != "0" {
			log.Warn().Str("scode", r.SCode).Str("smsg", r.SMsg).Int("index", i).Msg("batch order item rejected")
			continue
		}
		req := reqs[i]
		out = append(out, &exchange.Order{
			ID:       r.OrdID,
			ClientID: req.ClientID,
			ReduceOnly: req.ReduceOnly,
			Pair:     req.Pair,
			Side:     req.Side,
			Type:     req.Type,
			Price:    req.Price,
			Amount:   req.Amount,
			Status:   exchange.StatusNew,
		})
	}
	return out, nil
}

// CancelOrder cancels an existing order.
func (o *OKXExchange) CancelOrder(pair, orderID string) error {
	instID := convertPair(pair)
	body := map[string]interface{}{
		"instId": instID,
		"ordId":  orderID,
	}

	_, err := o.request("POST", "/api/v5/trade/cancel-order", body)
	return err
}

// GetOrder fetches a single order by ID.
func (o *OKXExchange) GetOrder(pair, orderID string) (*exchange.Order, error) {
	instID := convertPair(pair)
	path := fmt.Sprintf("/api/v5/trade/order?instId=%s&ordId=%s", instID, orderID)

	data, err := o.request("GET", path, nil)
	if err != nil {
		return nil, err
	}

	var orders []struct {
		OrdID    string `json:"ordId"`
		ClOrdID  string `json:"clOrdId"`
		InstID   string `json:"instId"`
		Side     string `json:"side"`
		OrdType  string `json:"ordType"`
		Px       string `json:"px"`
		Sz       string `json:"sz"`
		FillSz   string `json:"accFillSz"`
		State    string `json:"state"`
		CTime    string `json:"cTime"`
	}
	if err := json.Unmarshal(data, &orders); err != nil {
		return nil, fmt.Errorf("parse order: %w", err)
	}
	if len(orders) == 0 {
		return nil, fmt.Errorf("order not found: %s", orderID)
	}

	ord := orders[0]
	ct, _ := strconv.ParseInt(ord.CTime, 10, 64)
	return &exchange.Order{
		ID:        ord.OrdID,
		ClientID:  ord.ClOrdID,
		Pair:      convertInstID(ord.InstID),
		Side:      exchange.OrderSide(ord.Side),
		Type:      exchange.OrderType(ord.OrdType),
		Price:     parseFloat(ord.Px),
		Amount:    parseFloat(ord.Sz),
		Filled:    parseFloat(ord.FillSz),
		Status:    convertStatus(ord.State),
		Timestamp: time.UnixMilli(ct),
	}, nil
}

// GetOpenOrders fetches all open orders for a pair.
func (o *OKXExchange) GetOpenOrders(pair string) ([]exchange.Order, error) {
	instID := convertPair(pair)
	path := fmt.Sprintf("/api/v5/trade/orders-pending?instId=%s", instID)

	data, err := o.request("GET", path, nil)
	if err != nil {
		return nil, err
	}

	var orders []struct {
		OrdID   string `json:"ordId"`
		ClOrdID string `json:"clOrdId"`
		InstID  string `json:"instId"`
		Side    string `json:"side"`
		OrdType string `json:"ordType"`
		Px      string `json:"px"`
		Sz      string `json:"sz"`
		FillSz  string `json:"accFillSz"`
		State   string `json:"state"`
		CTime   string `json:"cTime"`
	}
	if err := json.Unmarshal(data, &orders); err != nil {
		return nil, fmt.Errorf("parse orders: %w", err)
	}

	result := make([]exchange.Order, 0, len(orders))
	for _, ord := range orders {
		ct, _ := strconv.ParseInt(ord.CTime, 10, 64)
		result = append(result, exchange.Order{
			ID:        ord.OrdID,
			ClientID:  ord.ClOrdID,
			Pair:      convertInstID(ord.InstID),
			Side:      exchange.OrderSide(ord.Side),
			Type:      exchange.OrderType(ord.OrdType),
			Price:     parseFloat(ord.Px),
			Amount:    parseFloat(ord.Sz),
			Filled:    parseFloat(ord.FillSz),
			Status:    convertStatus(ord.State),
			Timestamp: time.UnixMilli(ct),
		})
	}
	return result, nil
}

// SubscribeTicker subscribes to real-time ticker updates via WebSocket.
func (o *OKXExchange) SubscribeTicker(pair string, handler func(exchange.Ticker)) error {
	instID := convertPair(pair)
	return o.wsPublic.subscribe("tickers", instID, func(data json.RawMessage) {
		var ticks []struct {
			InstID  string `json:"instId"`
			BidPx   string `json:"bidPx"`
			AskPx   string `json:"askPx"`
			Last    string `json:"last"`
			High24h string `json:"high24h"`
			Low24h  string `json:"low24h"`
			Vol24h  string `json:"vol24h"`
			TS      string `json:"ts"`
		}
		if err := json.Unmarshal(data, &ticks); err != nil || len(ticks) == 0 {
			log.Warn().Err(err).Str("pair", pair).Msg("OKX WS: bad ticker payload")
			return
		}
		tick := ticks[len(ticks)-1]
		ts, _ := strconv.ParseInt(tick.TS, 10, 64)
		handler(exchange.Ticker{
			Pair:      pair,
			Bid:       parseFloat(tick.BidPx),
			Ask:       parseFloat(tick.AskPx),
			Last:      parseFloat(tick.Last),
			High24h:   parseFloat(tick.High24h),
			Low24h:    parseFloat(tick.Low24h),
			Volume24h: parseFloat(tick.Vol24h),
			Timestamp: time.UnixMilli(ts),
		})
	})
}

// SubscribeCandles calls handler once for every completed candle. OKX also
// pushes the still-forming candle several times a second; those are skipped.
func (o *OKXExchange) SubscribeCandles(pair, timeframe string, handler func(exchange.Candle)) error {
	return o.wsBusiness.subscribe("candle"+normalizeBar(timeframe), convertPair(pair), func(data json.RawMessage) {
		// Rows are [ts, o, h, l, c, vol, volCcy, volCcyQuote, confirm]
		var rows [][]string
		if err := json.Unmarshal(data, &rows); err != nil {
			log.Warn().Err(err).Str("pair", pair).Msg("OKX WS: bad candle payload")
			return
		}
		for _, row := range rows {
			if len(row) < 9 || row[8] != "1" {
				continue
			}
			ts, _ := strconv.ParseInt(row[0], 10, 64)
			handler(exchange.Candle{
				Pair:      pair,
				Timestamp: time.UnixMilli(ts),
				Open:      parseFloat(row[1]),
				High:      parseFloat(row[2]),
				Low:       parseFloat(row[3]),
				Close:     parseFloat(row[4]),
				Volume:    parseFloat(row[5]),
				Timeframe: timeframe,
			})
		}
	})
}

// SubscribeOrderBook subscribes to real-time order book updates.
func (o *OKXExchange) SubscribeOrderBook(pair string, handler func(exchange.OrderBook)) error {
	instID := convertPair(pair)
	return o.wsPublic.subscribe("books5", instID, func(data json.RawMessage) {
		var books []struct {
			Asks [][]string `json:"asks"`
			Bids [][]string `json:"bids"`
			TS   string     `json:"ts"`
		}
		if err := json.Unmarshal(data, &books); err != nil {
			return
		}
		if len(books) == 0 {
			return
		}
		b := books[0]
		ob := exchange.OrderBook{Pair: pair}
		for _, ask := range b.Asks {
			if len(ask) >= 2 {
				ob.Asks = append(ob.Asks, exchange.PriceLevel{Price: parseFloat(ask[0]), Amount: parseFloat(ask[1])})
			}
		}
		for _, bid := range b.Bids {
			if len(bid) >= 2 {
				ob.Bids = append(ob.Bids, exchange.PriceLevel{Price: parseFloat(bid[0]), Amount: parseFloat(bid[1])})
			}
		}
		ts, _ := strconv.ParseInt(b.TS, 10, 64)
		ob.Timestamp = time.UnixMilli(ts)
		handler(ob)
	})
}

// SubscribeOrders subscribes to OKX private WS for order fill events.
func (o *OKXExchange) SubscribeOrders(handler func(exchange.Trade)) error {
	o.orderMu.Lock()
	o.orderHandlers = append(o.orderHandlers, handler)
	first := len(o.orderHandlers) == 1
	o.orderMu.Unlock()
	if !first {
		return nil // loops already running
	}

	// Without fills the grid stops cycling, so a failed connect is retried in
	// the background. REST reconciliation covers fills in the meantime.
	conn, err := o.connectPrivate()
	if err != nil {
		log.Error().Err(err).Msg("OKX private WS connect failed, retrying in background")
	} else {
		log.Info().Msg("OKX private WS authenticated")
		o.wsPrivMu.Lock()
		o.wsPrivConn = conn
		o.wsPrivMu.Unlock()
	}

	// Read loop in goroutine
	go o.privateWSReadLoop()

	// Fill reconciliation loop
	go o.reconciliationLoop()

	return nil
}

// connectPrivate dials the private WS, logs in and subscribes to order updates.
func (o *OKXExchange) connectPrivate() (*websocket.Conn, error) {
	conn, _, err := websocket.DefaultDialer.Dial(wsURL(o.config.Testnet, "private"), nil)
	if err != nil {
		return nil, fmt.Errorf("private WS dial: %w", err)
	}
	if err := o.loginPrivate(conn); err != nil {
		conn.Close()
		return nil, err
	}
	return conn, nil
}

func (o *OKXExchange) loginPrivate(conn *websocket.Conn) error {
	conn.SetWriteDeadline(time.Now().Add(wsWriteTimeout))
	conn.SetReadDeadline(time.Now().Add(10 * time.Second))

	ts := WSTimestamp()
	if err := conn.WriteJSON(map[string]interface{}{
		"op": "login",
		"args": []map[string]string{{
			"apiKey":     o.config.APIKey,
			"passphrase": o.config.Passphrase,
			"timestamp":  ts,
			"sign":       Sign(ts, "GET", "/users/self/verify", "", o.config.SecretKey),
		}},
	}); err != nil {
		return fmt.Errorf("WS login write: %w", err)
	}

	// OKX may send notices before the login result, so wait for the result itself.
	for {
		_, msg, err := conn.ReadMessage()
		if err != nil {
			return fmt.Errorf("WS login read: %w", err)
		}
		var resp struct {
			Event string `json:"event"`
			Code  string `json:"code"`
			Msg   string `json:"msg"`
		}
		if err := json.Unmarshal(msg, &resp); err != nil {
			return fmt.Errorf("WS login response: %w", err)
		}
		if resp.Event == "error" || (resp.Event == "login" && resp.Code != "0") {
			return fmt.Errorf("WS login failed: code=%s msg=%s", resp.Code, resp.Msg)
		}
		if resp.Event == "login" {
			break
		}
	}

	if err := conn.WriteJSON(map[string]interface{}{
		"op": "subscribe",
		"args": []map[string]string{
			{"channel": "orders", "instType": "SWAP"},
			{"channel": "account"},
		},
	}); err != nil {
		return fmt.Errorf("WS subscribe orders: %w", err)
	}
	return nil
}

// dispatchFill sends a fill trade to all registered handlers.
func (o *OKXExchange) dispatchFill(trade exchange.Trade) {
	o.orderMu.Lock()
	// Dedup: skip if this order was already dispatched
	if o.dispatchedOrders[trade.OrderID] || o.dispatchedBefore[trade.OrderID] {
		o.orderMu.Unlock()
		log.Debug().Str("order_id", trade.OrderID).Msg("Fill dedup: skipping already dispatched")
		return
	}
	o.dispatchedOrders[trade.OrderID] = true
	// Prevent unbounded growth, but keep the last 1000: reconciliation looks at
	// recent orders again, and a fill booked twice would distort the profit.
	if len(o.dispatchedOrders) >= 1000 {
		o.dispatchedBefore = o.dispatchedOrders
		o.dispatchedOrders = make(map[string]bool)
	}
	handlers := make([]func(exchange.Trade), len(o.orderHandlers))
	copy(handlers, o.orderHandlers)
	o.orderMu.Unlock()

	for _, h := range handlers {
		h(trade)
	}
}

// privateWSReadLoop reads from private WS with proper blocking + ping.
func (o *OKXExchange) privateWSReadLoop() {
	// Ping goroutine — sends keepalive every 25s
	pingDone := make(chan struct{})
	go func() {
		ticker := time.NewTicker(wsPingInterval)
		defer ticker.Stop()
		for {
			select {
			case <-ticker.C:
				o.wsPrivMu.Lock()
				if o.wsPrivConn != nil {
					o.wsPrivConn.SetWriteDeadline(time.Now().Add(wsWriteTimeout))
					o.wsPrivConn.WriteMessage(websocket.TextMessage, []byte("ping"))
				}
				o.wsPrivMu.Unlock()
			case <-pingDone:
				return
			case <-o.wsDone:
				return
			}
		}
	}()
	defer close(pingDone)

	for {
		select {
		case <-o.wsDone:
			return
		default:
		}

		o.wsPrivMu.Lock()
		conn := o.wsPrivConn
		o.wsPrivMu.Unlock()
		if conn == nil {
			o.reconnectPrivateWS()
			continue
		}

		// Blocking read with 60s deadline (must be > ping interval of 25s)
		conn.SetReadDeadline(time.Now().Add(60 * time.Second))
		_, msg, err := conn.ReadMessage()
		if err != nil {
			if isShutdown(o.wsDone) {
				return
			}
			log.Warn().Err(err).Msg("OKX private WS read error, reconnecting...")
			o.reconnectPrivateWS()
			continue
		}

		msgStr := string(msg)
		if msgStr == "pong" {
			continue
		}

		o.handlePrivateWSMessage(msg)
	}
}

// handlePrivateWSMessage parses and dispatches private WS messages.
func (o *OKXExchange) handlePrivateWSMessage(msg []byte) {
	var wsMsg struct {
		Event string `json:"event"`
		Code  string `json:"code"`
		Msg   string `json:"msg"`
		Arg   struct {
			Channel string `json:"channel"`
		} `json:"arg"`
		Data json.RawMessage `json:"data"`
	}
	if err := json.Unmarshal(msg, &wsMsg); err != nil {
		return
	}
	if wsMsg.Event == "error" {
		log.Error().Str("code", wsMsg.Code).Str("msg", wsMsg.Msg).Msg("OKX private WS error event")
		return
	}
	if wsMsg.Data == nil {
		return // subscribe acks and notices
	}

	switch wsMsg.Arg.Channel {
	case "orders":
		o.handleOrderUpdate(wsMsg.Data)
	case "account":
		// Account updates — could track balance changes
		log.Debug().RawJSON("data", wsMsg.Data).Msg("Account update received")
	}
}

// handleOrderUpdate parses order fill events and dispatches to handlers.
func (o *OKXExchange) handleOrderUpdate(data json.RawMessage) {
	var orders []struct {
		OrdID    string `json:"ordId"`
		InstID   string `json:"instId"`
		ClOrdID  string `json:"clOrdId"`
		Side     string `json:"side"`
		OrdType  string `json:"ordType"`
		Px       string `json:"px"`
		Sz       string `json:"sz"`
		FillSz   string `json:"accFillSz"`
		FillPx   string `json:"avgPx"`
		Fee      string `json:"fee"`
		FeeCcy   string `json:"feeCcy"`
		PnL      string `json:"pnl"`
		State    string `json:"state"`
		TS       string `json:"uTime"`
	}
	if err := json.Unmarshal(data, &orders); err != nil {
		return
	}

	for _, ord := range orders {
		// A cancelled order may have filled in part before
		if ord.State != "filled" && ord.State != "canceled" {
			continue
		}
		fillSz := parseFloat(ord.FillSz)
		if fillSz == 0 {
			continue
		}

		ts, _ := strconv.ParseInt(ord.TS, 10, 64)
		trade := exchange.Trade{
			ID:          ord.OrdID,
			OrderID:     ord.OrdID,
			Pair:        convertInstID(ord.InstID),
			Side:        exchange.OrderSide(ord.Side),
			Price:       parseFloat(ord.FillPx),
			Amount:      fillSz,
			Fee:         parseFloat(ord.Fee),
			FeeCurrency: ord.FeeCcy,
			PnL:         parseFloat(ord.PnL),
			Timestamp:   time.UnixMilli(ts),
		}

		log.Info().
			Str("order_id", ord.OrdID).
			Str("side", ord.Side).
			Float64("price", trade.Price).
			Float64("amount", trade.Amount).
			Msg("Order filled via WS")

		o.dispatchFill(trade)
	}
}

// isShutdown checks if the done channel is closed.
func isShutdown(done chan struct{}) bool {
	select {
	case <-done:
		return true
	default:
		return false
	}
}

// reconciliationLoop periodically checks for missed fills via REST.
func (o *OKXExchange) reconciliationLoop() {
	ticker := time.NewTicker(60 * time.Second)
	defer ticker.Stop()

	for {
		select {
		case <-o.wsDone:
			return
		case <-ticker.C:
			o.reconcileFills()
		}
	}
}

// reconcileOverlapSec re-checks this much already-covered time on every run, as
// history can lag behind the fill. Repeats are dropped by dispatchFill.
const reconcileOverlapSec = 600

// reconcileFills queries recent closed orders via REST API and checks for fills we missed.
func (o *OKXExchange) reconcileFills() {
	o.reconcileMu.Lock()
	lastTS := o.lastReconcileTS
	o.reconcileMu.Unlock()

	now := time.Now().Unix()
	if lastTS == 0 {
		// First run — process all history (fresh-account catch-up; dedup map
		// guards re-dispatch) instead of silently skipping pre-start fills.
		log.Info().Msg("Fill reconciliation: first run, catching up recent fills")
	}

	// Query OKX closed orders via REST.
	// FIX(11-05): after/before params filter results to empty (verified live on
	// both semantics) — fetch without them and filter client-side by uTime.
	endpoint := "/api/v5/trade/orders-history-archive?instType=SWAP&limit=100"
	data, err := o.request("GET", endpoint, nil)
	if err != nil {
		// Keep lastReconcileTS so the next run covers this window again.
		log.Warn().Err(err).Msg("Fill reconciliation: REST query failed")
		return
	}

	var rows []struct {
		OrdID  string `json:"ordId"`
		InstID string `json:"instId"`
		Side   string `json:"side"`
		Sz     string `json:"accFillSz"`
		State  string `json:"state"`
		AvgPx  string `json:"avgPx"`
		Fee    string `json:"fee"`
		FeeCcy string `json:"feeCcy"`
		PnL    string `json:"pnl"`
		UTime  string `json:"uTime"`
	}
	// FIX(11-05): o.request returns the raw data array, not the wrapped
	// {code,data} envelope — unmarshal directly into the slice.
	if err := json.Unmarshal(data, &rows); err != nil {
		// Keep lastReconcileTS so the next run covers this window again.
		log.Warn().Err(err).Msg("Fill reconciliation: parse failed")
		return
	}

	for _, ord := range rows {
		// A cancelled order may have filled in part before
		if ord.State != "filled" && ord.State != "canceled" {
			continue
		}
		uts, _ := strconv.ParseInt(ord.UTime, 10, 64)
		if lastTS > 0 && uts <= (lastTS-reconcileOverlapSec)*1000 {
			continue // outside window; lastTS==0 (first run) = catch-up all
		}
		fillSz := parseFloat(ord.Sz)
		if fillSz == 0 {
			continue
		}

		ts, _ := strconv.ParseInt(ord.UTime, 10, 64)
		trade := exchange.Trade{
			ID:        ord.OrdID,
			OrderID:   ord.OrdID,
			Pair:      convertInstID(ord.InstID),
			Side:      exchange.OrderSide(ord.Side),
			Price:     parseFloat(ord.AvgPx),
			Amount:    fillSz,
			Fee:         parseFloat(ord.Fee),
			FeeCurrency: ord.FeeCcy,
			PnL:         parseFloat(ord.PnL),
			Timestamp: time.UnixMilli(ts),
		}

		o.dispatchFill(trade)
	}

	o.reconcileMu.Lock()
	o.lastReconcileTS = now
	o.reconcileMu.Unlock()
}

// reconnectPrivateWS retries until connected or shut down.
func (o *OKXExchange) reconnectPrivateWS() {
	o.wsPrivMu.Lock()
	if o.wsPrivConn != nil {
		o.wsPrivConn.Close()
		o.wsPrivConn = nil
	}
	o.wsPrivMu.Unlock()

	for backoff := time.Second; ; backoff = nextBackoff(backoff) {
		if !sleepOrDone(backoff, o.wsDone) {
			return
		}
		conn, err := o.connectPrivate()
		if err != nil {
			log.Error().Err(err).Msg("Private WS reconnect failed")
			continue
		}
		o.wsPrivMu.Lock()
		if isShutdown(o.wsDone) {
			o.wsPrivMu.Unlock()
			conn.Close()
			return
		}
		o.wsPrivConn = conn
		o.wsPrivMu.Unlock()
		log.Info().Msg("Private WS reconnected and authenticated")
		go o.reconcileFills() // pick up fills missed while disconnected
		return
	}
}

// Close shuts down the exchange client.
func (o *OKXExchange) Close() error {
	o.closeOnce.Do(func() {
		close(o.wsDone)
		o.wsPublic.close()
		o.wsBusiness.close()
		o.wsPrivMu.Lock()
		if o.wsPrivConn != nil {
			o.wsPrivConn.Close()
		}
		o.wsPrivMu.Unlock()
		o.httpClient.CloseIdleConnections()
	})
	return nil
}

// normalizeBar maps "1h", "4h", "1d", "1w" to OKX's upper-case spelling. "m" is
// left alone: OKX uses "1m" for a minute and "1M" for a month.
func normalizeBar(tf string) string {
	if tf == "" {
		return tf
	}
	switch last := tf[len(tf)-1:]; last {
	case "h", "d", "w":
		return tf[:len(tf)-1] + strings.ToUpper(last)
	}
	return tf
}

// Helper: convert "BTC-USDT" → "BTC-USDT" (OKX uses same format)
func convertPair(pair string) string {
	return strings.ReplaceAll(pair, "/", "-")
}

// Helper: convert "BTC-USDT" back to "BTC-USDT"
func convertInstID(instID string) string {
	return instID // same format
}

func convertStatus(state string) exchange.OrderStatus {
	switch state {
	case "live":
		return exchange.StatusNew
	case "partially_filled":
		return exchange.StatusPartiallyFilled
	case "filled":
		return exchange.StatusFilled
	case "canceled":
		return exchange.StatusCanceled
	default:
		return exchange.StatusRejected
	}
}

func parseFloat(s string) float64 {
	v, _ := strconv.ParseFloat(s, 64)
	return v
}

func parseInt(s string) int {
	v, _ := strconv.Atoi(s)
	return v
}

func contains(ss []string, s string) bool {
	for _, v := range ss {
		if v == s {
			return true
		}
	}
	return false
}

// Ensure OKXExchange implements Exchange interface at compile time.
var _ exchange.Exchange = (*OKXExchange)(nil)

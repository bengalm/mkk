// Package datahub reads market structure (estimated liquidation levels, order
// book depth, open interest) from a datahub server: github.com/bengalm/datahub.
package datahub

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strings"
	"time"
)

const (
	timeout  = 40 * time.Second // a first request makes datahub fetch about ten sources
	maxReply = 4 << 20
	maxStale = 600 // seconds
)

// Cluster is a price zone where many positions would be liquidated. It is a model
// estimate, not an order on the exchange.
type Cluster struct {
	Lo       float64 `json:"lo"`
	Hi       float64 `json:"hi"`
	Center   float64 `json:"center"`
	Notional float64 `json:"notional_musd"`
	Dist     float64 `json:"dist"` // share of the price, 0.02 = 2%
}

// Snapshot is the part of a datahub snapshot used here. A nil section is missing
// or too old.
type Snapshot struct {
	Liq    *LiqMap
	Market *Market
}

// LiqMap holds the liquidation clusters: longs below the price, shorts above it.
type LiqMap struct {
	Price        float64   `json:"px"`
	Long         []Cluster `json:"long_clusters"`
	Short        []Cluster `json:"short_clusters"`
	NearestLong  *Cluster  `json:"nearest_long"`
	NearestShort *Cluster  `json:"nearest_short"`
}

// Market holds order book and positioning data. datahub reports a value it could
// not fetch as 0.
type Market struct {
	OI struct {
		Chg15m float64 `json:"chg_15m_pct"`
	} `json:"oi"`
	Book struct {
		Bid1Pct float64 `json:"bid_usd_1pct"`
		Ask1Pct float64 `json:"ask_usd_1pct"`
	} `json:"book"`
	LongShort float64 `json:"ls_ratio"` // accounts, all contracts of the coin
	BasisBp   float64 `json:"basis_bp"`
}

// Client talks to one server.
type Client struct {
	url, token string
	http       *http.Client
}

// New creates a Client.
func New(baseURL, token string) *Client {
	return &Client{
		url: strings.TrimRight(baseURL, "/"), token: strings.TrimSpace(token),
		http: &http.Client{
			Timeout: timeout,
			// Go would send the token header along to another host
			CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse },
		},
	}
}

// Snapshot returns the current data of a swap such as BTC-USDT-SWAP.
func (c *Client) Snapshot(ctx context.Context, pair string) (Snapshot, error) {
	var none Snapshot
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, c.url+"/api/snapshot?inst="+url.QueryEscape(pair), nil)
	if err != nil {
		return none, err
	}
	req.Header.Set("X-Datahub-Token", c.token)
	resp, err := c.http.Do(req)
	if err != nil {
		return none, fmt.Errorf("datahub 请求失败: %w", err)
	}
	defer resp.Body.Close()
	if resp.StatusCode == http.StatusUnauthorized {
		return none, fmt.Errorf("datahub 令牌不正确")
	}
	if resp.StatusCode != http.StatusOK {
		return none, fmt.Errorf("datahub 返回 HTTP %d", resp.StatusCode)
	}
	var raw struct {
		Liq    *LiqMap        `json:"liqmap"`
		Market *Market        `json:"market"`
		Stale  map[string]int `json:"stale_s"` // -1 = never fetched
	}
	if err := json.NewDecoder(io.LimitReader(resp.Body, maxReply)).Decode(&raw); err != nil {
		return none, fmt.Errorf("datahub 的回复无法识别: %w", err)
	}
	usable := func(key string) bool {
		age, ok := raw.Stale[key]
		return ok && age >= 0 && age <= maxStale
	}
	var s Snapshot
	if raw.Liq != nil && raw.Liq.Price > 0 && usable("liqmap") {
		s.Liq = raw.Liq
	}
	if usable("market") {
		s.Market = raw.Market
	}
	if s.Liq == nil && s.Market == nil {
		return none, fmt.Errorf("datahub 没有 %s 的可用数据", pair)
	}
	return s, nil
}

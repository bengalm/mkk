package gridmgr

import (
	"fmt"
	"sync"
	"time"

	"github.com/bengalm/mkk/pkg/exchange"
)

const (
	chartTTL     = 10 * time.Second
	chartCandles = 120
)

var chartTimeframes = map[string]bool{"5m": true, "15m": true, "1H": true, "4H": true, "1D": true}

type chart struct {
	mu      sync.Mutex // held while fetching, so viewers share one request
	candles []exchange.Candle
	at      time.Time
}

type charts struct {
	mu sync.Mutex
	m  map[string]*chart
}

// Candles returns recent candles of a pair on the dashboard, oldest first.
func (m *Manager) Candles(pair, timeframe string) ([]exchange.Candle, error) {
	m.mu.Lock()
	_, known := m.slots[pair]
	m.mu.Unlock()
	if !known || !chartTimeframes[timeframe] {
		return nil, fmt.Errorf("没有 %s %s 的图表", pair, timeframe)
	}
	key := pair + " " + timeframe
	m.charts.mu.Lock()
	if m.charts.m == nil {
		m.charts.m = make(map[string]*chart)
	}
	c := m.charts.m[key]
	if c == nil {
		c = &chart{}
		m.charts.m[key] = c
	}
	m.charts.mu.Unlock()

	c.mu.Lock()
	defer c.mu.Unlock()
	if time.Since(c.at) < chartTTL {
		return c.candles, nil
	}
	candles, err := m.opt.Exchange.GetCandles(exchange.CandleRequest{Pair: pair, Timeframe: timeframe, Limit: chartCandles})
	if err != nil {
		return nil, err
	}
	c.candles, c.at = candles, time.Now()
	return candles, nil
}

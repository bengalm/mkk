package backtest

import (
	"math"
	"testing"
	"time"

	"github.com/bengalm/mkk/pkg/exchange"
	"github.com/bengalm/mkk/pkg/strategy"
	"github.com/bengalm/mkk/pkg/strategy/dca"
	"github.com/bengalm/mkk/pkg/strategy/grid"
	"github.com/bengalm/mkk/pkg/strategy/rsi"
)

func TestShortAccounting(t *testing.T) {
	e := NewEngine(1000)
	e.processSignal(strategy.TradeSignal{Action: strategy.ActionSell, Price: 100, Amount: 5}, time.Time{})
	e.processSignal(strategy.TradeSignal{Action: strategy.ActionCloseShort, Price: 90}, time.Time{})
	if e.balance != 1050 {
		t.Fatalf("balance %v, want 1050", e.balance)
	}
}

func TestStrategiesRunAndTrade(t *testing.T) {
	var candles []exchange.Candle
	for i := 0; i < 400; i++ {
		c := 100 + 20*math.Sin(float64(i)/10)
		candles = append(candles, exchange.Candle{Pair: "ETH-USDT", Open: c, High: c + 1, Low: c - 1, Close: c, Volume: 1, Timestamp: time.Unix(int64(i)*3600, 0)})
	}
	for _, s := range []strategy.Strategy{&rsi.RSIStrategy{}, &dca.DCAStrategy{}, &grid.GridStrategy{}} {
		r := NewEngine(10000).Run(candles, s)
		if r == nil {
			t.Fatalf("%s: no result", s.Name())
		}
		if r.InitialBalance != 10000 || math.Abs(r.FinalBalance-10000-r.TotalPnL) > 0.01 {
			t.Fatalf("%s: initial=%v final=%v pnl=%v", s.Name(), r.InitialBalance, r.FinalBalance, r.TotalPnL)
		}
		// Grid fills limit orders, which the backtester does not simulate.
		if s.Name() != "grid" && r.TotalTrades == 0 {
			t.Fatalf("%s: no trades", s.Name())
		}
	}
}

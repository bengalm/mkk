package trader

import (
	"errors"
	"testing"
	"time"

	"github.com/bengalm/mkk/pkg/eventbus"
	"github.com/bengalm/mkk/pkg/exchange"
	"github.com/bengalm/mkk/pkg/strategy"
)

type fakeEx struct {
	exchange.Exchange
	err      error
	orders   []exchange.OrderRequest
	balances []exchange.Balance
}

func (f *fakeEx) PlaceOrder(r exchange.OrderRequest) (*exchange.Order, error) {
	if f.err != nil {
		return nil, f.err
	}
	f.orders = append(f.orders, r)
	return &exchange.Order{ID: "1"}, nil
}
func (f *fakeEx) GetBalance(...string) ([]exchange.Balance, error) { return f.balances, nil }

func (f *fakeEx) GetTicker(string) (*exchange.Ticker, error) {
	return &exchange.Ticker{Last: 9}, nil
}

func sig(a strategy.SignalAction, price, amount float64) strategy.TradeSignal {
	return strategy.TradeSignal{Action: a, Pair: "P", Price: price, Amount: amount, Type: exchange.OrderMarket}
}

func TestCloseAllowedPastLossLimitAndRetriable(t *testing.T) {
	ex := &fakeEx{}
	e := NewEngine(ex, nil, DefaultRiskConfig(), nil, nil)
	e.processSignal(sig(strategy.ActionBuy, 10, 4))
	e.processSignal(sig(strategy.ActionBuy, 20, 1))
	if p := e.positions["P"]; p == nil || p.Amount != 5 || p.EntryPrice != 12 {
		t.Fatalf("position %+v", p)
	}
	e.dailyPnL = -1000

	ex.err = errors.New("timeout")
	e.processSignal(sig(strategy.ActionCloseLong, 100, 5))
	if e.positions["P"] == nil {
		t.Fatal("position forgotten after failed close")
	}
	ex.err = nil
	e.processSignal(sig(strategy.ActionCloseLong, 100, 5))
	if e.positions["P"] != nil {
		t.Fatal("close blocked by risk limits")
	}
	if last := ex.orders[len(ex.orders)-1]; last.Amount != 5 || !last.ReduceOnly {
		t.Fatalf("close order %+v", last)
	}
}

func TestMissingBalanceIsNotDrawdown(t *testing.T) {
	ex := &fakeEx{balances: []exchange.Balance{{Currency: "USDT", Total: 100}}}
	e := NewEngine(ex, nil, DefaultRiskConfig(), nil, nil)
	if err := e.Start(); err != nil {
		t.Fatal(err)
	}
	ex.balances = nil
	e.checkRiskLimits()
	if !e.isRunning() {
		t.Fatal("engine stopped on missing balance data")
	}
	e.Stop()
	e.Stop()
}

type initSignal struct{ strategy.BaseStrategy }

func (s *initSignal) Init(_ map[string]interface{}, ex exchange.Exchange, bus *eventbus.EventBus) error {
	s.InitBase("t", ex, bus)
	s.EmitSignal(sig(strategy.ActionBuy, 10, 1))
	return nil
}
func (s *initSignal) OnTick(exchange.Ticker)        {}
func (s *initSignal) OnCandle(exchange.Candle)      {}
func (s *initSignal) OnFill(exchange.Trade)         {}
func (s *initSignal) Stats() map[string]interface{} { return nil }

func TestSignalsBeforeStartAreKept(t *testing.T) {
	e := NewEngine(&fakeEx{}, nil, DefaultRiskConfig(), nil, nil)
	s := &initSignal{}
	if err := e.AddStrategy(s, nil); err != nil {
		t.Fatal(err)
	}
	time.Sleep(20 * time.Millisecond) // let the consumer run first
	if err := e.Start(); err != nil {
		t.Fatal(err)
	}
	defer e.Stop()
	s.EmitSignal(sig(strategy.ActionBuy, 10, 1))
	for i := 0; i < 100; i++ {
		if p := e.GetPositions()["P"]; p != nil && p.Amount == 2 {
			return
		}
		time.Sleep(10 * time.Millisecond)
	}
	t.Fatalf("signals lost: %+v", e.GetPositions()["P"])
}

type closer struct {
	initSignal
	err   error
	calls int
}

func (c *closer) EmergencyClose(string) error { c.calls++; return c.err }

func TestDrawdownClosesBeforeStopping(t *testing.T) {
	ex := &fakeEx{balances: []exchange.Balance{{Currency: "USDT", Total: 100}}}
	e := NewEngine(ex, nil, DefaultRiskConfig(), nil, nil)
	c := &closer{err: errors.New("timeout")}
	if err := e.AddStrategy(c, nil); err != nil {
		t.Fatal(err)
	}
	if err := e.Start(); err != nil {
		t.Fatal(err)
	}
	for i := 0; i < 100 && len(e.GetPositions()) == 0; i++ {
		time.Sleep(10 * time.Millisecond)
	}
	ex.balances = []exchange.Balance{{Currency: "USDT", Total: 50}}
	e.checkRiskLimits()
	if !e.isRunning() {
		t.Fatal("engine stopped although the strategy could not close")
	}
	c.err = nil
	e.checkRiskLimits()
	if e.isRunning() || c.calls != 2 || len(e.GetPositions()) != 0 {
		t.Fatalf("running=%v calls=%d positions=%v", e.isRunning(), c.calls, e.GetPositions())
	}
}

package gridmgr

import (
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/bengalm/mkk/pkg/exchange"
	"github.com/bengalm/mkk/pkg/trader"
)

const (
	sol  = "SOL-USDT-SWAP"
	doge = "DOGE-USDT-SWAP"
	btc  = "BTC-USDT-SWAP"
)

// fakeExchange trades several pairs in memory.
type fakeExchange struct {
	exchange.Exchange
	mu        sync.Mutex
	prices    map[string]float64
	live      map[string]exchange.Order
	market    []exchange.OrderRequest
	positions map[string]exchange.Position
	ticks     map[string]func(exchange.Ticker)
	onFill    func(exchange.Trade)
	seq       int
	tickerErr error
}

func newFake() *fakeExchange {
	return &fakeExchange{
		prices:    map[string]float64{sol: 60, doge: 0.05, btc: 50000},
		live:      map[string]exchange.Order{},
		positions: map[string]exchange.Position{},
		ticks:     map[string]func(exchange.Ticker){},
	}
}

func (f *fakeExchange) Swaps() (map[string]exchange.Instrument, error) {
	return map[string]exchange.Instrument{
		sol:              {Pair: sol, TickSize: 0.01, LotSize: 0.01, MinSize: 0.01, CtVal: 1},
		doge:             {Pair: doge, TickSize: 0.00001, LotSize: 0.01, MinSize: 0.01, CtVal: 1000},
		btc:              {Pair: btc, TickSize: 0.1, LotSize: 0.01, MinSize: 0.01, CtVal: 0.01},
		"USDC-USDT-SWAP": {Pair: "USDC-USDT-SWAP", TickSize: 0.0001, LotSize: 1, MinSize: 1, CtVal: 10},
	}, nil
}

func (f *fakeExchange) GetInstrument(p string) (exchange.Instrument, error) {
	all, _ := f.Swaps()
	return all[p], nil
}

func (f *fakeExchange) GetTicker(p string) (*exchange.Ticker, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.tickerErr != nil {
		return nil, f.tickerErr
	}
	return &exchange.Ticker{Pair: p, Last: f.prices[p]}, nil
}

func (f *fakeExchange) GetCandles(r exchange.CandleRequest) ([]exchange.Candle, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	p := f.prices[r.Pair]
	out := make([]exchange.Candle, r.Limit)
	for i := range out {
		out[i] = exchange.Candle{Open: p, High: p * 1.02, Low: p * 0.98, Close: p, Volume: 1}
	}
	return out, nil
}

func (f *fakeExchange) GetBalance(...string) ([]exchange.Balance, error) {
	return []exchange.Balance{{Currency: "USDT", Available: 1000, Total: 1000}}, nil
}

func (f *fakeExchange) GetPositions(pairs ...string) ([]exchange.Position, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if p, ok := f.positions[pairs[0]]; ok {
		return []exchange.Position{p}, nil
	}
	return nil, nil
}

func (f *fakeExchange) PlaceOrder(r exchange.OrderRequest) (*exchange.Order, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.seq++
	o := exchange.Order{ID: fmt.Sprint(f.seq), ClientID: r.ClientID, Pair: r.Pair, Side: r.Side, Price: r.Price, Amount: r.Amount, ReduceOnly: r.ReduceOnly}
	if r.Type == exchange.OrderMarket {
		f.market = append(f.market, r)
		delete(f.positions, r.Pair)
	} else {
		f.live[o.ID] = o
	}
	return &o, nil
}

func (f *fakeExchange) BatchPlaceOrders(rs []exchange.OrderRequest) ([]*exchange.Order, error) {
	var out []*exchange.Order
	for _, r := range rs {
		o, _ := f.PlaceOrder(r)
		out = append(out, o)
	}
	return out, nil
}

func (f *fakeExchange) CancelOrder(_, id string) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	delete(f.live, id)
	return nil
}

func (f *fakeExchange) GetOpenOrders(p string) ([]exchange.Order, error) { return f.orders(p), nil }

func (f *fakeExchange) orders(pair string) (out []exchange.Order) {
	f.mu.Lock()
	defer f.mu.Unlock()
	for _, o := range f.live {
		if o.Pair == pair {
			out = append(out, o)
		}
	}
	return
}

func (f *fakeExchange) SubscribeTicker(p string, h func(exchange.Ticker)) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.ticks[p] = h
	return nil
}
func (f *fakeExchange) SubscribeCandles(string, string, func(exchange.Candle)) error { return nil }
func (f *fakeExchange) SubscribeOrders(h func(exchange.Trade)) error                 { f.onFill = h; return nil }
func (f *fakeExchange) Unsubscribe(p, _ string) {
	f.mu.Lock()
	defer f.mu.Unlock()
	delete(f.ticks, p)
}

func (f *fakeExchange) hold(p string, size float64) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.positions[p] = exchange.Position{Pair: p, Side: exchange.Buy, Size: size, EntryPrice: f.prices[p]}
}

func (f *fakeExchange) move(p string, price float64) {
	f.mu.Lock()
	f.prices[p] = price
	h := f.ticks[p]
	f.mu.Unlock()
	h(exchange.Ticker{Pair: p, Last: price})
}

func ranking(t *testing.T, body string) {
	t.Helper()
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) { fmt.Fprint(w, body) }))
	old := rankingURL
	rankingURL = srv.URL
	t.Cleanup(func() { rankingURL = old; srv.Close() })
}

// session starts an engine and manager over ex, as a process start would.
func session(t *testing.T, ex *fakeExchange, dir string, cfg map[string]interface{}) (*Manager, *trader.Engine) {
	t.Helper()
	ranking(t, "[]")
	e := trader.NewEngine(ex, nil, trader.DefaultRiskConfig(), nil, nil)
	if err := e.Start(); err != nil {
		t.Fatal(err)
	}
	quit := make(chan struct{})
	t.Cleanup(func() { close(quit); e.Stop() })
	m := New(Options{Exchange: ex, Engine: e, Config: cfg, Dir: dir})
	if err := m.Run(quit); err != nil {
		t.Fatal(err)
	}
	return m, e
}

func settings(pair string) Settings {
	return Settings{Pair: pair, Direction: "both", MarginUSDT: 100, Leverage: 3, SpacingPct: 0.5, Levels: 10, MaxLossPct: 20}
}

func status(m *Manager, pair string) string {
	m.dropViews()
	for _, v := range m.List() {
		if v.Pair == pair {
			return v.Status
		}
	}
	return ""
}

func eventually(t *testing.T, what string, ok func() bool) {
	t.Helper()
	for i := 0; i < 300; i++ {
		if ok() {
			return
		}
		time.Sleep(10 * time.Millisecond)
	}
	t.Fatal("timed out: " + what)
}

func TestSeveralPairsRunSideBySide(t *testing.T) {
	ex := newFake()
	m, _ := session(t, ex, t.TempDir(), map[string]interface{}{"pair": sol, "direction": "both", "quantity_per_grid": 0.5})
	for _, p := range []string{doge, btc} {
		if err := m.Start(settings(p), false); err != nil {
			t.Fatal(p, err)
		}
	}
	if err := m.Start(settings(doge), false); err == nil {
		t.Fatal("same pair started twice")
	}
	for _, p := range []string{sol, doge, btc} {
		if status(m, p) != "running" || len(ex.orders(p)) == 0 {
			t.Fatalf("%s: status=%s orders=%d", p, status(m, p), len(ex.orders(p)))
		}
	}

	// Sizes follow the contract value, prices keep the pair's precision
	inst, _ := ex.Swaps()
	for _, p := range []string{doge, btc} {
		total, prices := 0.0, map[float64]bool{}
		for _, o := range ex.orders(p) {
			total += o.Amount * o.Price * inst[p].CtVal
			prices[o.Price] = true
		}
		if total < 150 || total > 310 {
			t.Errorf("%s: orders worth %.1f USDT, want up to 300", p, total)
		}
		if len(prices) < 8 {
			t.Errorf("%s: only %d distinct levels", p, len(prices))
		}
	}

	// A fill reaches only its own grid
	o := ex.orders(doge)[0]
	before := len(ex.orders(sol)) + len(ex.orders(btc))
	ex.CancelOrder(doge, o.ID)
	ex.onFill(exchange.Trade{ID: o.ID, OrderID: o.ID, Pair: doge, Side: o.Side, Price: o.Price, Amount: o.Amount})
	eventually(t, "fill", func() bool {
		m.dropViews()
		for _, v := range m.List() {
			if v.Pair == doge {
				return v.Stats["trades"] == 1
			}
		}
		return false
	})
	if after := len(ex.orders(sol)) + len(ex.orders(btc)); after != before {
		t.Fatal("fill touched another grid")
	}
}

func TestStopLossEndsOnlyItsGrid(t *testing.T) {
	ex, dir := newFake(), t.TempDir()
	m, e := session(t, ex, dir, nil)
	for _, p := range []string{sol, doge} {
		ex.hold(p, 1)
		if err := m.Start(settings(p), false); !errors.Is(err, ErrPositionExists) {
			t.Fatalf("existing position not reported: %v", err)
		}
		if status(m, p) != "" {
			t.Fatal("rejected grid left in the list")
		}
		if err := m.Start(settings(p), true); err != nil {
			t.Fatal(err)
		}
	}
	ex.move(doge, 0.01)
	eventually(t, "stop-loss", func() bool { return status(m, doge) == "halted" })
	if status(m, sol) != "running" || len(ex.orders(doge)) != 0 || len(ex.market) != 1 || ex.market[0].Pair != doge {
		t.Fatalf("sol=%s market=%+v", status(m, sol), ex.market)
	}

	// After a restart the stopped-out grid stays off, the other one resumes
	e.Stop()
	m2, _ := session(t, ex, dir, nil)
	if a, b := status(m2, doge), status(m2, sol); a != "halted" || b != "running" {
		t.Fatalf("after restart: doge=%s sol=%s", a, b)
	}
	if err := m2.Start(settings(doge), false); err != nil {
		t.Fatal("cannot start again:", err)
	}
}

func TestStop(t *testing.T) {
	ex, dir := newFake(), t.TempDir()
	cfg := map[string]interface{}{"pair": sol, "direction": "both", "quantity_per_grid": 0.5}
	ex.hold(sol, 2)
	m, e := session(t, ex, dir, cfg)
	if err := m.Stop(sol, false); err != nil {
		t.Fatal(err)
	}
	if len(ex.market) != 0 || len(ex.orders(sol)) != 0 || ex.ticks[sol] != nil {
		t.Fatalf("market=%v orders=%d", ex.market, len(ex.orders(sol)))
	}
	e.Stop()

	// The config.yaml pair stays off once stopped on the page
	m, _ = session(t, ex, dir, cfg)
	if got := status(m, sol); got != "" {
		t.Fatalf("config pair came back: %s", got)
	}
	if err := m.Start(settings(sol), true); err != nil {
		t.Fatal(err)
	}
	if err := m.Stop(sol, true); err != nil {
		t.Fatal(err)
	}
	if len(ex.market) != 1 || len(ex.orders(sol)) != 0 {
		t.Fatalf("market=%v orders=%d", ex.market, len(ex.orders(sol)))
	}
}

func TestStartRejects(t *testing.T) {
	ex := newFake()
	m, e := session(t, ex, t.TempDir(), nil)
	for name, change := range map[string]func(*Settings){
		"unknown pair":  func(s *Settings) { s.Pair = "FOO-USDT-SWAP" },
		"stablecoin":    func(s *Settings) { s.Pair = "USDC-USDT-SWAP" },
		"too little":    func(s *Settings) { s.Pair, s.MarginUSDT = btc, 1 },
		"above balance": func(s *Settings) { s.MarginUSDT = 5000 },
		"above share":   func(s *Settings) { s.MarginUSDT = 950 },
		"leverage":      func(s *Settings) { s.Leverage = 100 },
		"loss limit":    func(s *Settings) { s.MaxLossPct = 0 },
		"spacing":       func(s *Settings) { s.SpacingPct = 0 },
		"direction":     func(s *Settings) { s.Direction = "up" },
	} {
		s := settings(sol)
		change(&s)
		if err := m.Start(s, false); err == nil {
			t.Errorf("%s: accepted", name)
		}
	}
	if len(m.List()) != 0 || len(ex.live) != 0 {
		t.Fatalf("left over: %v, %d orders", m.List(), len(ex.live))
	}
	e.Stop()
	if err := m.Start(settings(sol), false); err == nil {
		t.Fatal("started without an engine")
	}
}

func TestFailedStartIsRetried(t *testing.T) {
	ex := newFake()
	ex.tickerErr = errors.New("timeout")
	m, _ := session(t, ex, t.TempDir(), map[string]interface{}{"pair": sol, "direction": "both", "quantity_per_grid": 0.5})
	if got := status(m, sol); got != "error" {
		t.Fatalf("status %s", got)
	}
	ex.tickerErr = nil
	m.startPending()
	if got := status(m, sol); got != "running" {
		t.Fatalf("status %s after retry", got)
	}
}

func TestCandidatesSkipStablecoinsAndUnlisted(t *testing.T) {
	names := []string{"btc", "usdt", "usdc", "leo", "doge", "sol", "a", "b", "c", "d"}
	ranking(t, `[{"symbol":"`+strings.Join(names, `"},{"symbol":"`)+`"}]`)
	list, live, err := New(Options{Exchange: newFake()}).Candidates()
	if err != nil || !live {
		t.Fatal(live, err)
	}
	if len(list) != 3 || list[0].Pair != btc || list[1].Pair != doge || list[2].Pair != sol {
		t.Fatalf("got %+v", list)
	}
}

func TestUpdate(t *testing.T) {
	ex, dir := newFake(), t.TempDir()
	cfg := map[string]interface{}{"pair": sol, "direction": "both", "quantity_per_grid": 0.5}
	m, e := session(t, ex, dir, cfg)
	if err := m.Start(settings(doge), false); err != nil {
		t.Fatal(err)
	}
	before := ex.orders(doge)
	change := Change{Pair: doge, MarginUSDT: 200, MaxLossPct: 10, Preview: true}
	if p, err := m.Update(change); err != nil || p.NewQuantity <= p.OldQuantity {
		t.Fatalf("%+v %v", p, err)
	}
	if after := ex.orders(doge); after[0].Amount != before[0].Amount {
		t.Fatal("preview changed orders")
	}
	change.Preview = false
	if _, err := m.Update(change); err != nil {
		t.Fatal(err)
	}
	change.MarginUSDT = 880 // together with SOL above 90%
	if _, err := m.Update(change); err == nil {
		t.Fatal("limit across grids ignored")
	}
	// The config.yaml grid becomes a managed one
	if _, err := m.Update(Change{Pair: sol, MarginUSDT: 80, MaxLossPct: 12}); err != nil {
		t.Fatal(err)
	}
	e.Stop()
	m, _ = session(t, ex, dir, cfg)
	for _, v := range m.List() {
		want := map[string]float64{sol: 80, doge: 200}[v.Pair]
		if v.MarginUSDT != want || v.FromConfig || v.Status != "running" {
			t.Fatalf("after restart: %+v", v)
		}
	}
}

func TestLossLimitIsPerGrid(t *testing.T) {
	ex := newFake()
	m, _ := session(t, ex, t.TempDir(), nil)
	for _, p := range []string{sol, doge} {
		if err := m.Start(settings(p), false); err != nil {
			t.Fatal(err)
		}
	}
	// 20% of 100 USDT, booked on DOGE only
	ex.onFill(exchange.Trade{ID: "x", OrderID: "x", Pair: doge, PnL: -21, Timestamp: time.Now().Add(time.Second)})
	eventually(t, "loss limit", func() bool { ex.move(doge, 0.05); return status(m, doge) == "halted" })
	ex.move(sol, 60)
	if status(m, sol) != "running" || len(ex.orders(sol)) == 0 {
		t.Fatal("the other grid was affected")
	}
}

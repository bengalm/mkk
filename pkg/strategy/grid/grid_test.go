package grid

import (
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"sync"
	"testing"
	"time"

	"github.com/bengalm/mkk/pkg/exchange"
)

// fakeExchange keeps orders in memory. Unimplemented methods panic via the nil
// embedded interface.
type fakeExchange struct {
	exchange.Exchange
	mu        sync.Mutex
	price     float64
	seq       int
	live      map[string]exchange.Order
	market    []exchange.OrderRequest
	positions []exchange.Position
	posErrs   int   // fail this many GetPositions calls
	batchErr  error // returned after accepting batchKeep orders
	batchKeep int
	reported  bool    // whether accepted orders are returned with batchErr
	recent    float64 // half-range of the latest 14 candles, default 1
}

func newFake(price float64) *fakeExchange {
	return &fakeExchange{price: price, live: map[string]exchange.Order{}}
}

func (f *fakeExchange) add(r exchange.OrderRequest) *exchange.Order {
	f.seq++
	o := exchange.Order{ID: fmt.Sprint(f.seq), Pair: r.Pair, Side: r.Side, Type: r.Type, Price: r.Price, Amount: r.Amount}
	if r.Type == exchange.OrderMarket {
		f.market = append(f.market, r)
	} else {
		f.live[o.ID] = o
	}
	return &o
}

func (f *fakeExchange) GetTicker(p string) (*exchange.Ticker, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	return &exchange.Ticker{Pair: p, Last: f.price}, nil
}

func (f *fakeExchange) GetCandles(req exchange.CandleRequest) ([]exchange.Candle, error) {
	out := make([]exchange.Candle, req.Limit)
	for i := range out {
		// Downtrend into 100, with bounces so RSI is not oversold
		left := float64(req.Limit - i)
		c := 160 - 6000/(left+100) + float64(i%2)*1.5
		half := 1.0
		if f.recent > 0 && i >= req.Limit-14 {
			half = f.recent
		}
		out[i] = exchange.Candle{Open: c, High: c + half, Low: c - half, Close: c, Volume: 1}
	}
	return out, nil
}

func (f *fakeExchange) GetBalance(...string) ([]exchange.Balance, error) {
	return []exchange.Balance{{Currency: "USDT", Available: 1000, Total: 1000}}, nil
}

func (f *fakeExchange) GetPositions(...string) ([]exchange.Position, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.posErrs > 0 {
		f.posErrs--
		return nil, errors.New("timeout")
	}
	return f.positions, nil
}

func (f *fakeExchange) PlaceOrder(r exchange.OrderRequest) (*exchange.Order, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.add(r), nil
}

func (f *fakeExchange) BatchPlaceOrders(rs []exchange.OrderRequest) ([]*exchange.Order, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	var out []*exchange.Order
	for i, r := range rs {
		if f.batchErr != nil && i >= f.batchKeep {
			break
		}
		out = append(out, f.add(r))
	}
	if f.batchErr != nil && !f.reported {
		out = nil
	}
	return out, f.batchErr
}

func (f *fakeExchange) CancelOrder(_, id string) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	delete(f.live, id)
	return nil
}

func (f *fakeExchange) GetOpenOrders(string) ([]exchange.Order, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	var out []exchange.Order
	for _, o := range f.live {
		out = append(out, o)
	}
	return out, nil
}

func (f *fakeExchange) sides() (buys, sells int) {
	f.mu.Lock()
	defer f.mu.Unlock()
	for _, o := range f.live {
		if o.Side == exchange.Buy {
			buys++
		} else {
			sells++
		}
	}
	return
}

func writeSignal(t *testing.T, path, dir string, ts time.Time) {
	t.Helper()
	data := fmt.Sprintf(`{"direction":%q,"confidence":0.9,"timestamp":%q}`, dir, ts.UTC().Format(time.RFC3339))
	if err := os.WriteFile(path, []byte(data), 0o600); err != nil {
		t.Fatal(err)
	}
}

func startGrid(t *testing.T, ex *fakeExchange, cfg map[string]interface{}) *GridStrategy {
	t.Helper()
	emergencyRetryDelay = time.Millisecond
	c := map[string]interface{}{
		"pair": "SOL-USDT-SWAP", "direction": "both", "grid_levels": 10, "spacing_pct": 1.0,
		"ai_signal_path": filepath.Join(t.TempDir(), "none.json"),
	}
	for k, v := range cfg {
		c[k] = v
	}
	g := &GridStrategy{}
	if err := g.Init(c, ex, nil); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(g.Stop)
	return g
}

func TestInitDowntrendDoesNotStopOutOnFirstTick(t *testing.T) {
	ex := newFake(100)
	g := startGrid(t, ex, map[string]interface{}{"direction": "auto"})
	if g.effectiveDir != DirShort {
		t.Fatalf("want short, got %s", g.effectiveDir)
	}
	g.OnTick(exchange.Ticker{Last: 100})
	if g.stopped {
		t.Fatalf("stopped out at entry price, stop=%v", g.stopLossPrice)
	}
}

func TestNoOrdersAfterEmergencyClose(t *testing.T) {
	ex := newFake(100)
	g := startGrid(t, ex, map[string]interface{}{"direction": "long"})
	g.OnTick(exchange.Ticker{Last: 1}) // far below any stop
	if !g.stopped {
		t.Fatal("stop-loss did not fire")
	}
	if err := g.rebuildGrid("auto_shift_poll"); err != nil {
		t.Fatal(err)
	}
	if b, s := ex.sides(); b+s != 0 {
		t.Fatalf("%d orders live after emergency close", b+s)
	}
}

func TestEmergencyCloseRetries(t *testing.T) {
	ex := newFake(100)
	g := startGrid(t, ex, nil)
	ex.positions = []exchange.Position{{Pair: g.pair, Side: exchange.Sell, Size: 2}}
	ex.posErrs = 2
	g.emergencyClose("test")
	if len(ex.market) != 1 || ex.market[0].Side != exchange.Buy || !ex.market[0].ReduceOnly {
		t.Fatalf("position not closed: %+v", ex.market)
	}
}

func TestPauseKeepsStopLossAndResumes(t *testing.T) {
	ex := newFake(100)
	g := startGrid(t, ex, map[string]interface{}{"direction": "long"})
	done := make(chan struct{})
	go func() { g.pauseGrid(); close(done) }()
	select {
	case <-done:
	case <-time.After(2 * time.Second):
		t.Fatal("pauseGrid deadlocked")
	}
	if b, s := ex.sides(); b+s != 0 {
		t.Fatal("orders left while paused")
	}
	g.resumeGrid()
	if b, _ := ex.sides(); b == 0 {
		t.Fatal("no orders after resume")
	}
	g.pauseGrid()
	g.OnTick(exchange.Ticker{Last: 1})
	if !g.stopped {
		t.Fatal("stop-loss ignored while paused")
	}
}

func TestDirectionChangeIgnoresCooldown(t *testing.T) {
	ex := newFake(100)
	sig := filepath.Join(t.TempDir(), "sig.json")
	writeSignal(t, sig, "long", time.Now().Add(-time.Minute))
	g := startGrid(t, ex, map[string]interface{}{"direction": "auto", "ai_signal_path": sig})
	if b, s := ex.sides(); b == 0 || s != 0 {
		t.Fatalf("long grid: buys=%d sells=%d", b, s)
	}
	writeSignal(t, sig, "short", time.Now())
	g.OnTick(exchange.Ticker{Last: 100})
	if b, s := ex.sides(); b != 0 || s == 0 {
		t.Fatalf("after switch to short: buys=%d sells=%d", b, s)
	}
	g.OnTick(exchange.Ticker{Last: 100})
	if g.stopped {
		t.Fatal("stopped out right after direction change")
	}
}

func TestFailedBatchDoesNotDuplicate(t *testing.T) {
	for _, reported := range []bool{true, false} {
		ex := newFake(100)
		ex.batchErr, ex.batchKeep, ex.reported = errors.New("timeout"), 4, reported
		g := startGrid(t, ex, nil)
		seen := map[float64]bool{}
		for _, o := range ex.live {
			if seen[o.Price] {
				t.Fatalf("reported=%v: duplicate order at %v", reported, o.Price)
			}
			seen[o.Price] = true
		}
		if len(g.activeOrders) != len(ex.live) || len(ex.live) != len(g.gridPrices) {
			t.Fatalf("reported=%v: tracked=%d live=%d levels=%d", reported, len(g.activeOrders), len(ex.live), len(g.gridPrices))
		}
	}
}

func TestLoadStateRoundTrip(t *testing.T) {
	ex := newFake(100)
	g := startGrid(t, ex, nil)
	g.statePath = filepath.Join(t.TempDir(), "state.json")
	g.profit = 12.5
	if err := g.SaveState(); err != nil {
		t.Fatal(err)
	}
	g.profit = 0
	if err := g.LoadState(); err != nil {
		t.Fatal(err)
	}
	if g.profit != 12.5 || len(g.activeOrders) != len(ex.live) {
		t.Fatalf("profit=%v orders=%d", g.profit, len(g.activeOrders))
	}
}

func TestConcurrentCallbacks(t *testing.T) {
	ex := newFake(100)
	g := startGrid(t, ex, nil)
	var wg sync.WaitGroup
	for _, f := range []func(){
		func() { g.OnTick(exchange.Ticker{Last: 100}) },
		func() { g.OnCandle(exchange.Candle{}) },
		func() { g.Stats() },
		func() {
			open, _ := ex.GetOpenOrders("")
			for _, o := range open {
				g.OnFill(exchange.Trade{OrderID: o.ID, Side: o.Side})
			}
		},
	} {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for i := 0; i < 20; i++ {
				f()
			}
		}()
	}
	wg.Wait()
	g.Stop()
	g.Stop()
}

func TestSuperTrendTurnsBearishInDecline(t *testing.T) {
	var h, l, c []float64
	for i := 0; i < 100; i++ {
		p := 200 - float64(i)*0.5
		h, l, c = append(h, p+1), append(l, p-1), append(c, p)
	}
	if dir, _ := calcSuperTrend(h, l, c, 10, 3); dir != -1 {
		t.Fatalf("direction %d after a steady decline", dir)
	}
}

// fill executes the live order at price, as the exchange would.
func (f *fakeExchange) fill(t *testing.T, g *GridStrategy, price float64) {
	t.Helper()
	f.mu.Lock()
	var o exchange.Order
	for _, l := range f.live {
		if l.Price == price {
			o = l
		}
	}
	delete(f.live, o.ID)
	f.mu.Unlock()
	if o.ID == "" {
		t.Fatalf("no live order at %v", price)
	}
	g.OnFill(exchange.Trade{OrderID: o.ID, Side: o.Side, Price: price})
}

func TestBothModeKeepsCycling(t *testing.T) {
	ex := newFake(100)
	g := startGrid(t, ex, nil)
	mid := len(g.gridPrices) / 2
	center, below := g.gridPrices[mid], g.gridPrices[mid-1]
	total := len(ex.live)

	// The level below already holds a buy, which closes this short.
	ex.fill(t, g, center)
	if len(ex.live) != total-1 {
		t.Fatalf("live=%d, want %d: must not stack a second order on a level", len(ex.live), total-1)
	}
	for i := 0; i < 5; i++ {
		ex.fill(t, g, below)  // buy → sell at center
		ex.fill(t, g, center) // sell → buy below
		if len(ex.live) != total-1 || len(g.activeOrders) != total-1 {
			t.Fatalf("cycle %d: live=%d tracked=%d, want %d", i, len(ex.live), len(g.activeOrders), total-1)
		}
	}
	for _, o := range ex.live {
		if (o.Side == exchange.Buy) != (o.Price < center) {
			t.Fatalf("%s at %v on the wrong side of %v", o.Side, o.Price, center)
		}
	}
}

func candleCheck(g *GridStrategy) {
	g.lastTrendChk, g.lastRebuild = time.Time{}, time.Time{}
	g.OnCandle(exchange.Candle{})
}

func TestVolatilitySpikePausesAndResumes(t *testing.T) {
	ex := newFake(100)
	g := startGrid(t, ex, nil)
	candleCheck(g)
	if g.paused {
		t.Fatal("paused in a calm market")
	}
	ex.recent = 10
	candleCheck(g)
	if !g.paused || len(ex.live) != 0 {
		t.Fatalf("paused=%v live=%d after a volatility spike", g.paused, len(ex.live))
	}
	ex.recent = 0
	candleCheck(g)
	if g.paused || len(ex.live) == 0 {
		t.Fatalf("paused=%v live=%d after calming down", g.paused, len(ex.live))
	}
}

func TestSpacingWidensOnceAndReturns(t *testing.T) {
	ex := newFake(100)
	g := startGrid(t, ex, map[string]interface{}{"volatility_filter": false, "spacing_pct": 0.3})
	ex.recent = 5
	candleCheck(g)
	wide := g.spacingPct
	if wide <= 0.3 || wide > 0.6 {
		t.Fatalf("spacing %v, want within (0.3, 0.6]", wide)
	}
	rebuilds := g.rebuildCount
	candleCheck(g)
	if g.spacingPct != wide || g.rebuildCount != rebuilds {
		t.Fatalf("spacing compounded: %v → %v", wide, g.spacingPct)
	}
	ex.recent = 0
	candleCheck(g)
	if g.spacingPct != 0.3 {
		t.Fatalf("spacing stuck at %v", g.spacingPct)
	}
}

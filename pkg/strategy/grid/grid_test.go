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
	reported  bool // whether accepted orders are returned with batchErr
	cancelErr error
	stop      *exchangeStop // stop-loss held by the exchange
	stopErr   error
	recent    float64 // half-range of the latest 14 candles, default 1
}

func newFake(price float64) *fakeExchange {
	return &fakeExchange{price: price, live: map[string]exchange.Order{}}
}

func (f *fakeExchange) add(r exchange.OrderRequest) *exchange.Order {
	f.seq++
	o := exchange.Order{ID: fmt.Sprint(f.seq), ClientID: r.ClientID, ReduceOnly: r.ReduceOnly, Pair: r.Pair, Side: r.Side, Type: r.Type, Price: r.Price, Amount: r.Amount}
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
	if f.cancelErr != nil {
		return f.cancelErr
	}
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

func (f *fakeExchange) SetStopLoss(_ string, side exchange.OrderSide, price float64) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.stopErr != nil {
		return f.stopErr
	}
	f.stop = &exchangeStop{side: side, price: price}
	return nil
}

func (f *fakeExchange) ClearStopLoss(string) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.stop = nil
	return nil
}

func (f *fakeExchange) hold(side exchange.OrderSide, size, entry float64) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.positions = nil
	if size > 0 {
		f.positions = []exchange.Position{{Pair: "SOL-USDT-SWAP", Side: side, Size: size, EntryPrice: entry}}
	}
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
		"state_path":     filepath.Join(t.TempDir(), "state.json"),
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

// tidy runs one maintenance round, as the background loop would.
func tidy(g *GridStrategy) {
	g.opMu.Lock()
	defer g.opMu.Unlock()
	g.maintain()
}

func TestBothModeStopFollowsPosition(t *testing.T) {
	for _, side := range []exchange.OrderSide{exchange.Buy, exchange.Sell} {
		ex := newFake(100)
		g := startGrid(t, ex, nil)
		g.OnTick(exchange.Ticker{Last: g.stopLow - 1})
		if g.stopped {
			t.Fatal("stopped without a position")
		}
		ex.hold(side, 2, 100)
		tidy(g)
		against, inFavour := g.stopLow-0.01, g.stopHigh+0.01
		want := g.stopLow
		if side == exchange.Sell {
			against, inFavour, want = inFavour, against, g.stopHigh
		}
		if ex.stop == nil || ex.stop.side != side || ex.stop.price != want {
			t.Fatalf("%s: exchange stop %+v, want %v", side, ex.stop, want)
		}
		g.lastRebuild = time.Now() // keep auto-shift out of it
		g.OnTick(exchange.Ticker{Last: inFavour})
		if g.stopped {
			t.Fatalf("%s: stopped on the winning side", side)
		}
		g.OnTick(exchange.Ticker{Last: against})
		if !g.stopped || len(ex.market) != 1 || ex.market[0].Side == side || ex.stop != nil {
			t.Fatalf("%s: stopped=%v market=%+v stop=%+v", side, g.stopped, ex.market, ex.stop)
		}
	}
}

func TestStopOnlyTightensWhileHolding(t *testing.T) {
	ex := newFake(100)
	g := startGrid(t, ex, nil)
	ex.hold(exchange.Buy, 1, 100)
	tidy(g)
	before := g.stopLow
	g.lowPrice -= 20
	g.refreshStops()
	if g.stopLow != before {
		t.Fatalf("stop loosened %v → %v", before, g.stopLow)
	}
	g.lowPrice += 25
	g.refreshStops()
	if g.stopLow <= before {
		t.Fatal("stop did not tighten")
	}
	tight := g.stopLow
	g.lowPrice -= 25
	ex.hold(exchange.Buy, 0, 0)
	tidy(g)
	if g.stopLow >= tight || ex.stop != nil {
		t.Fatalf("anchor kept after closing: %v, exchange stop %+v", g.stopLow, ex.stop)
	}
}

func TestExchangeStopIsRetried(t *testing.T) {
	ex := newFake(100)
	ex.stopErr = errors.New("rejected")
	g := startGrid(t, ex, nil)
	ex.hold(exchange.Buy, 1, 100)
	tidy(g)
	ex.stopErr = nil
	tidy(g)
	if ex.stop == nil {
		t.Fatal("exchange stop not retried")
	}
}

func TestExchangeStopFillHaltsGrid(t *testing.T) {
	ex := newFake(100)
	g := startGrid(t, ex, nil)
	ex.hold(exchange.Buy, 1, 100)
	tidy(g)
	ex.price = g.stopLow - 1
	ex.hold(exchange.Buy, 0, 0)
	tidy(g)
	if !g.stopped || len(ex.live) != 0 {
		t.Fatalf("stopped=%v live=%d", g.stopped, len(ex.live))
	}
}

func TestRebuildKeepsPositionCovered(t *testing.T) {
	for dir, side := range map[string]exchange.OrderSide{"long": exchange.Buy, "short": exchange.Sell} {
		ex := newFake(100)
		g := startGrid(t, ex, map[string]interface{}{"direction": dir})
		size := g.quantityPerGrid * 2.5
		ex.hold(side, size, 101)
		g.lastRebuild = time.Time{}
		if err := g.rebuildGrid("auto_shift"); err != nil {
			t.Fatal(err)
		}
		covered := 0.0
		for _, o := range ex.live {
			if !o.ReduceOnly {
				continue
			}
			covered += o.Amount
			if o.Side == side || (side == exchange.Buy && o.Price <= 101) || (side == exchange.Sell && o.Price >= 100) {
				t.Fatalf("%s: bad close order %+v", dir, o)
			}
		}
		if diff := covered - size; diff > 1e-6 || diff < -1e-6 {
			t.Fatalf("%s: close orders cover %v of %v", dir, covered, size)
		}
	}
}

func TestFailedCancelIsRetried(t *testing.T) {
	ex := newFake(100)
	g := startGrid(t, ex, nil)
	ex.cancelErr = errors.New("timeout")
	_ = g.EmergencyClose("test")
	if len(ex.live) == 0 || len(g.orphans) != len(ex.live) {
		t.Fatalf("live=%d orphans=%d", len(ex.live), len(g.orphans))
	}
	ex.cancelErr = nil
	ex.hold(exchange.Buy, 1, 100) // one of them filled in the meantime
	tidy(g)
	if len(ex.live) != 0 || len(g.orphans) != 0 || len(ex.market) != 1 {
		t.Fatalf("live=%d orphans=%d market=%+v", len(ex.live), len(g.orphans), ex.market)
	}
}

func TestEmergencyCloseReportsFailureAndRetries(t *testing.T) {
	ex := newFake(100)
	g := startGrid(t, ex, nil)
	ex.hold(exchange.Buy, 1, 100)
	ex.posErrs = 3
	if err := g.EmergencyClose("test"); err == nil {
		t.Fatal("failure not reported")
	}
	tidy(g)
	if len(ex.market) != 1 || g.closePending {
		t.Fatalf("market=%+v pending=%v", ex.market, g.closePending)
	}
}

func TestRestartResumesState(t *testing.T) {
	path := filepath.Join(t.TempDir(), "state.json")
	cfg := map[string]interface{}{"state_path": path}
	ex := newFake(100)
	g := startGrid(t, ex, cfg)
	ex.hold(exchange.Buy, 1, 100)
	tidy(g)
	g.profit, g.startEquity, g.stopLow = 12.5, 1200, 97.5
	if err := g.SaveState(); err != nil {
		t.Fatal(err)
	}
	// Crash: orders stay live, one of them placed by hand
	ex.add(exchange.OrderRequest{Pair: g.pair, Side: exchange.Buy, Price: 50, Amount: 1})
	n := startGrid(t, ex, cfg)
	if n.profit != 12.5 || n.startEquity != 1200 || n.stopLow < 97.5 {
		t.Fatalf("profit=%v equity=%v stop=%v", n.profit, n.startEquity, n.stopLow)
	}
	if len(ex.live) != len(n.activeOrders)+1 {
		t.Fatalf("live=%d tracked=%d: want only the manual order extra", len(ex.live), len(n.activeOrders))
	}

	_ = n.EmergencyClose("test")
	ex.hold(exchange.Buy, 0, 0)
	if f := startGrid(t, ex, cfg); f.profit != 0 || f.startEquity != 1000 {
		t.Fatalf("resumed after an emergency close: profit=%v equity=%v", f.profit, f.startEquity)
	}
}

func opening(ex *fakeExchange) map[float64]float64 {
	out := map[float64]float64{}
	for _, o := range ex.live {
		if !o.ReduceOnly {
			out[o.Price] = o.Amount
		}
	}
	return out
}

func TestLossLimit(t *testing.T) {
	ex := newFake(100)
	ex.hold(exchange.Buy, 2, 110) // taken over 20 USDT under water
	g := startGrid(t, ex, map[string]interface{}{"margin_usdt": 100.0, "max_loss_pct": 10.0})
	g.OnTick(exchange.Ticker{Last: 100})
	if g.stopped || g.pnl() != 0 {
		t.Fatalf("old loss counted: pnl=%v", g.pnl())
	}
	g.OnTick(exchange.Ticker{Last: 96}) // -8
	if g.stopped {
		t.Fatal("closed below the limit")
	}
	// Half is closed at a loss: realized replaces unrealized, the sum stays
	ex.hold(exchange.Buy, 1, 110)
	g.OnFill(exchange.Trade{OrderID: "own-market-order", Pair: g.pair, Side: exchange.Sell, PnL: -14, Timestamp: time.Now().Add(time.Second)})
	if g.pnl() != -8 {
		t.Fatalf("pnl=%v, want -8", g.pnl())
	}
	g.OnFill(exchange.Trade{OrderID: "old", Pair: g.pair, PnL: -500, Timestamp: time.Now().Add(-time.Hour)})
	if g.pnl() != -8 {
		t.Fatal("history counted")
	}
	g.OnTick(exchange.Ticker{Last: 93})
	if !g.stopped {
		t.Fatalf("limit missed: loss=%v", g.loss())
	}
}

func TestLossSurvivesRestart(t *testing.T) {
	cfg := map[string]interface{}{"margin_usdt": 100.0, "state_path": filepath.Join(t.TempDir(), "s.json")}
	ex := newFake(100)
	g := startGrid(t, ex, cfg)
	g.profit = -6
	g.Stop()
	if n := startGrid(t, ex, cfg); n.loss() != 6 {
		t.Fatalf("loss=%v after restart", n.loss())
	} else {
		n.Stop()
	}
	cfg["reset_loss"] = true
	if n := startGrid(t, ex, cfg); n.loss() != 0 || n.profit != -6 {
		t.Fatalf("loss=%v profit=%v after reset", n.loss(), n.profit)
	}
}

func TestPositionStaysWithinMargin(t *testing.T) {
	ex := newFake(100)
	g := startGrid(t, ex, map[string]interface{}{"margin_usdt": 100.0})
	ex.hold(exchange.Buy, g.maxPosition-g.quantityPerGrid, 100)
	g.lastRebuild = time.Time{}
	if err := g.rebuildGrid("auto_shift"); err != nil {
		t.Fatal(err)
	}
	if b, s := ex.sides(); b != 1 || s < 5 {
		t.Fatalf("buys=%d sells=%d, want room for one buy", b, s)
	}
}

func TestResize(t *testing.T) {
	ex := newFake(100)
	g := startGrid(t, ex, map[string]interface{}{"margin_usdt": 100.0})
	before := opening(ex)
	if _, err := g.Resize(200, 10, ResizeOptions{}); err != nil {
		t.Fatal(err)
	}
	after := opening(ex)
	if len(after) != len(before) || len(g.activeOrders) != len(ex.live) {
		t.Fatalf("levels %d → %d", len(before), len(after))
	}
	for p := range before {
		if after[p] != g.quantityPerGrid || after[p] <= before[p] {
			t.Fatalf("level %v: %v → %v", p, before[p], after[p])
		}
	}
	if _, err := g.Resize(0.01, 10, ResizeOptions{}); err == nil || g.marginUSDT != 200 {
		t.Fatal("impossible amount applied")
	}

	// Smaller, position kept: nothing may add to it
	ex.hold(exchange.Buy, 4, 100)
	plan, err := g.Resize(100, 10, ResizeOptions{})
	if err != nil || plan.Excess != 4-plan.MaxPosition || len(ex.market) != 0 {
		t.Fatalf("%+v %v", plan, err)
	}
	if b, s := ex.sides(); b != 0 || s == 0 {
		t.Fatalf("buys=%d sells=%d with an oversized long", b, s)
	}
	// Same again, now reducing
	plan, err = g.Resize(100, 10, ResizeOptions{Reduce: true})
	if err != nil || len(ex.market) != 1 || ex.market[0].Amount != plan.Excess || ex.market[0].Side != exchange.Sell || !ex.market[0].ReduceOnly {
		t.Fatalf("%+v %v %+v", plan, err, ex.market)
	}
}

func TestResizeRefusesInstantClose(t *testing.T) {
	ex := newFake(100)
	g := startGrid(t, ex, map[string]interface{}{"margin_usdt": 100.0, "max_loss_pct": 10.0})
	g.profit = -8
	if _, err := g.Resize(50, 10, ResizeOptions{}); !errors.Is(err, ErrLossTooHigh) || g.marginUSDT != 100 {
		t.Fatalf("err=%v margin=%v", err, g.marginUSDT)
	}
	if _, err := g.Resize(50, 10, ResizeOptions{ResetLoss: true}); err != nil {
		t.Fatal(err)
	}
	g.OnTick(exchange.Ticker{Last: 100})
	if g.stopped || g.profit != -8 {
		t.Fatalf("stopped=%v profit=%v", g.stopped, g.profit)
	}
}

func TestResizeKeepsOrderThatCannotBeCancelled(t *testing.T) {
	ex := newFake(100)
	g := startGrid(t, ex, map[string]interface{}{"margin_usdt": 100.0})
	n := len(ex.live)
	ex.cancelErr = errors.New("already filled")
	if _, err := g.Resize(200, 10, ResizeOptions{}); err != nil {
		t.Fatal(err)
	}
	if len(ex.live) != n || len(g.activeOrders) != n {
		t.Fatalf("live=%d tracked=%d, want %d: levels doubled", len(ex.live), len(g.activeOrders), n)
	}
}

func TestExchangeStopFillEventHaltsGrid(t *testing.T) {
	ex := newFake(100)
	g := startGrid(t, ex, nil)
	ex.hold(exchange.Buy, 1, 100)
	tidy(g)
	ex.price = g.stopLow - 1
	ex.hold(exchange.Buy, 0, 0)
	g.OnFill(exchange.Trade{OrderID: "algo", Pair: g.pair, Side: exchange.Sell, PnL: -5, Timestamp: time.Now().Add(time.Second)})
	if !g.stopped {
		t.Fatal("grid goes on after the exchange stop")
	}
}

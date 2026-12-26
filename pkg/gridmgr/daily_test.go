package gridmgr

import (
	"errors"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/bengalm/mkk/pkg/exchange"
	"github.com/bengalm/mkk/pkg/trader"
)

type messages struct {
	mu   sync.Mutex
	list []string
}

func (n *messages) add(s string) { n.mu.Lock(); defer n.mu.Unlock(); n.list = append(n.list, s) }
func (n *messages) count(part string) (c int) {
	n.mu.Lock()
	defer n.mu.Unlock()
	for _, s := range n.list {
		if strings.Contains(s, part) {
			c++
		}
	}
	return
}

func dailySession(t *testing.T, ex *fakeExchange, dir string, n *messages) (*Manager, func()) {
	t.Helper()
	ranking(t, "[]")
	e := trader.NewEngine(ex, nil, trader.DefaultRiskConfig(), nil, nil)
	if err := e.Start(); err != nil {
		t.Fatal(err)
	}
	quit := make(chan struct{})
	stop := sync.OnceFunc(func() { close(quit); e.Stop() })
	t.Cleanup(stop)
	m := New(Options{Exchange: ex, Engine: e, Dir: dir, MaxDailyLoss: 10, Notify: n.add, Config: map[string]interface{}{
		"pair": sol, "direction": "both", "margin_usdt": 100.0, "spacing_pct": 0.5, "grid_levels": 10, "max_loss_pct": 90.0,
	}})
	if err := m.Run(quit); err != nil {
		t.Fatal(err)
	}
	return m, stop
}

func lose(id, pair string, usdt float64, at time.Time) exchange.Trade {
	return exchange.Trade{ID: id, OrderID: id, Pair: pair, Side: exchange.Sell, Price: 1, Amount: 1, PnL: -usdt + 0.5, Fee: -0.5, Timestamp: at}
}

func TestDailyLossEndsAllGrids(t *testing.T) {
	ex, n, dir := newFake(), &messages{}, t.TempDir()
	m, stop := dailySession(t, ex, dir, n)
	if err := m.Start(settings(doge), false); err != nil {
		t.Fatal(err)
	}
	now := time.Now()
	ex.onFill(lose("a", sol, 6, now))
	ex.onFill(lose("a", sol, 6, now))                     // repeated by the exchange
	ex.onFill(lose("b", btc, 50, now))                    // no grid on that pair
	ex.onFill(lose("c", sol, 50, now.Add(-48*time.Hour))) // another day
	if v := m.Daily(); v.PnL != -6 || v.Locked {
		t.Fatalf("%+v", v)
	}

	// The sum survives a restart, including the repeated fills after it
	stop()
	m2, stop2 := dailySession(t, ex, dir, n)
	ex.onFill(lose("a", sol, 6, now))
	if v := m2.Daily(); v.PnL != -6 {
		t.Fatalf("%+v", v)
	}
	ex.hold(doge, 1)
	ex.onFill(lose("d", doge, 4, now))
	eventually(t, "all halted", func() bool { return status(m2, sol) == "halted" && status(m2, doge) == "halted" })
	if left := len(ex.orders(sol)) + len(ex.orders(doge)); left != 0 {
		t.Fatalf("%d orders left", left)
	}
	ex.mu.Lock()
	closed := len(ex.market)
	ex.mu.Unlock()
	if closed == 0 {
		t.Fatal("position not closed")
	}
	if err := m2.Start(settings(btc), false); err == nil || !strings.Contains(err.Error(), "每日上限") {
		t.Fatal(err)
	}
	eventually(t, "message", func() bool { return n.count("每日上限") == 1 })

	// A profit on the way out does not lift the stop, nor does a restart
	ex.onFill(exchange.Trade{ID: "e", Pair: doge, PnL: 100, Timestamp: now})
	stop2()
	m3, _ := dailySession(t, ex, dir, n)
	if !m3.Daily().Locked || status(m3, sol) != "halted" || status(m3, doge) != "halted" {
		t.Fatalf("%+v %s %s", m3.Daily(), status(m3, sol), status(m3, doge))
	}

	// The next day: grids stay halted until started by hand
	m3.daily.mu.Lock()
	m3.daily.st.Date = "2000-01-01"
	m3.daily.save()
	m3.daily.mu.Unlock()
	if v := m3.Daily(); v.Locked || v.PnL != 0 {
		t.Fatalf("%+v", v)
	}
	m3.startPending()
	if status(m3, sol) != "halted" {
		t.Fatal("started by itself")
	}
	if err := m3.Start(settings(sol), false); err != nil {
		t.Fatal(err)
	}
}

func TestSetDirectionIsSaved(t *testing.T) {
	ex, n, dir := newFake(), &messages{}, t.TempDir()
	m, stop := dailySession(t, ex, dir, n)
	if err := m.SetDirection(sol, "long", false); err != nil {
		t.Fatal(err)
	}
	if b, s := sides(ex, sol); b == 0 || s != 0 {
		t.Fatalf("%d buys, %d sells", b, s)
	}
	if m.SetDirection(btc, "long", false) == nil || m.SetDirection(sol, "up", false) == nil {
		t.Fatal("accepted")
	}
	stop()
	m2, _ := dailySession(t, ex, dir, n)
	for _, v := range m2.List() {
		if v.Pair == sol && v.Direction != "long" {
			t.Fatal(v.Direction)
		}
	}
}

func TestAIFailuresAreReportedOnce(t *testing.T) {
	ex, a, n := newFake(), &fakeAnalyst{}, &messages{}
	a.set("", errors.New("额度用完"))
	ranking(t, "[]")
	e := trader.NewEngine(ex, nil, trader.DefaultRiskConfig(), nil, nil)
	if err := e.Start(); err != nil {
		t.Fatal(err)
	}
	quit := make(chan struct{})
	t.Cleanup(func() { close(quit); e.Stop() })
	m := New(Options{Exchange: ex, Engine: e, Dir: t.TempDir(), Analyst: a, Notify: n.add, Config: map[string]interface{}{
		"pair": sol, "direction": "auto", "spacing_pct": 0.5, "grid_levels": 10, "margin_usdt": 100.0,
	}})
	m.aiTick, m.aiRetry = 5*time.Millisecond, 5*time.Millisecond
	if err := m.Run(quit); err != nil {
		t.Fatal(err)
	}
	eventually(t, "many failures", func() bool { return a.calls() > 6 })
	if c := n.count("额度用完"); c != 1 {
		t.Fatalf("%d messages", c)
	}
	a.set("short", nil)
	eventually(t, "recovery", func() bool { return n.count("恢复") == 1 })
}

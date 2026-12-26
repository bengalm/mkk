package gridmgr

import (
	"context"
	"errors"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/bengalm/mkk/pkg/ai"
	"github.com/bengalm/mkk/pkg/exchange"
	"github.com/bengalm/mkk/pkg/trader"
)

type fakeAnalyst struct {
	mu    sync.Mutex
	trend ai.Trend

	suggestion ai.Suggestion
	err        error
	prompts    []string
}

func (f *fakeAnalyst) Model() string { return "fake" }
func (f *fakeAnalyst) Analyze(_ context.Context, p string) (ai.Trend, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.prompts = append(f.prompts, p)
	return f.trend, f.err
}
func (f *fakeAnalyst) Suggest(_ context.Context, p string) (ai.Suggestion, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.prompts = append(f.prompts, p)
	return f.suggestion, f.err
}
func (f *fakeAnalyst) set(dir string, err error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.trend, f.err = ai.Trend{Direction: dir, Confidence: 0.8, Reason: "r"}, err
}
func (f *fakeAnalyst) calls() int { f.mu.Lock(); defer f.mu.Unlock(); return len(f.prompts) }

func aiSession(t *testing.T, ex *fakeExchange, dir string, a Analyst) *Manager {
	t.Helper()
	ranking(t, "[]")
	e := trader.NewEngine(ex, nil, trader.DefaultRiskConfig(), nil, nil)
	if err := e.Start(); err != nil {
		t.Fatal(err)
	}
	quit := make(chan struct{})
	t.Cleanup(func() { close(quit); e.Stop() })
	m := New(Options{Exchange: ex, Engine: e, Dir: dir, Analyst: a, Config: map[string]interface{}{
		"pair": sol, "direction": "auto", "spacing_pct": 0.5, "grid_levels": 10, "margin_usdt": 100.0,
	}})
	if err := m.Run(quit); err != nil {
		t.Fatal(err)
	}
	return m
}

func sides(ex *fakeExchange, pair string) (buys, sells int) {
	for _, o := range ex.orders(pair) {
		if o.Side == exchange.Buy {
			buys++
		} else {
			sells++
		}
	}
	return
}

func TestAIDecidesDirectionAndSurvivesRestart(t *testing.T) {
	ex, a, dir := newFake(), &fakeAnalyst{}, t.TempDir()
	a.set("short", nil)
	m := aiSession(t, ex, dir, a)
	eventually(t, "short grid", func() bool { b, s := sides(ex, sol); return b == 0 && s > 0 })
	v := m.AI()
	if len(v.Pairs) != 1 || !v.Pairs[0].Fresh || v.IntervalMin != 60 {
		t.Fatalf("%+v", v)
	}
	if until := time.Until(*v.Pairs[0].Next); until < 59*time.Minute || until > time.Hour {
		t.Fatalf("next in %v", until)
	}
	if p := a.prompts[0]; !strings.Contains(p, sol) || !strings.Contains(p, "EMA200=60") || strings.Contains(p, "1000") {
		t.Fatalf("prompt:\n%s", p)
	}
	if err := m.SetAIInterval(240); err != nil {
		t.Fatal(err)
	}
	// Longer than the signal is valid: asks again when it expires, not later
	if until := time.Until(*m.AI().Pairs[0].Next); until > 131*time.Minute {
		t.Fatalf("a gap without a signal: next in %v", until)
	}

	m2 := aiSession(t, ex, dir, a)
	eventually(t, "restarted grid", func() bool { return len(m2.AI().Pairs) == 1 })
	time.Sleep(50 * time.Millisecond)
	if v := m2.AI(); a.calls() != 1 || v.IntervalMin != 240 || !v.Pairs[0].Fresh {
		t.Fatalf("calls=%d %+v", a.calls(), v)
	}
}

func TestAIFailureKeepsTheGridRunning(t *testing.T) {
	ex, a := newFake(), &fakeAnalyst{}
	a.set("", errors.New("额度用完"))
	m := aiSession(t, ex, t.TempDir(), a)
	eventually(t, "error shown", func() bool { v := m.AI(); return len(v.Pairs) == 1 && v.Pairs[0].Error == "额度用完" })
	p := m.AI().Pairs[0]
	if p.Fresh || time.Until(*p.Next) < 4*time.Minute || len(ex.orders(sol)) == 0 || status(m, sol) != "running" {
		t.Fatalf("%+v", p)
	}
	if m.AskNow() == nil {
		t.Fatal("asked again at once")
	}
	for _, n := range []int{-1, 1, 14, 721} {
		if m.SetAIInterval(n) == nil {
			t.Errorf("interval %d accepted", n)
		}
	}
	if err := m.SetAIInterval(0); err != nil || m.AI().Pairs[0].Next != nil {
		t.Fatal("not off", err)
	}
}

package grid

import (
	"errors"
	"path/filepath"
	"testing"
	"time"

	"github.com/bengalm/mkk/pkg/exchange"
)

func TestSetDirection(t *testing.T) {
	ex := newFake(100)
	sig := filepath.Join(t.TempDir(), "sig.json")
	g := startGrid(t, ex, map[string]interface{}{"ai_signal_path": sig})
	g.profit = -3
	if err := g.SetDirection("up", false); err == nil {
		t.Fatal("invalid direction accepted")
	}
	if err := g.SetDirection("long", false); err != nil {
		t.Fatal(err)
	}
	if b, s := ex.sides(); b == 0 || s != 0 {
		t.Fatalf("long: %d buys, %d sells", b, s)
	}

	// auto applies the signal at once and follows later ones
	writeSignal(t, sig, "short", time.Now())
	if err := g.SetDirection("auto", false); err != nil {
		t.Fatal(err)
	}
	if b, s := ex.sides(); b != 0 || s == 0 || !g.autoTrend {
		t.Fatalf("auto: %d buys, %d sells", b, s)
	}
	// Without a signal the built-in detection decides; the fake market falls
	if err := g.SetDirection("both", false); err != nil {
		t.Fatal(err)
	}
	if b, s := ex.sides(); b == 0 || s == 0 {
		t.Fatalf("both: %d buys, %d sells", b, s)
	}
	writeSignal(t, sig, "long", time.Now().Add(-24*time.Hour))
	if err := g.SetDirection("auto", false); err != nil {
		t.Fatal(err)
	}
	if g.effectiveDir != DirShort {
		t.Fatalf("detected %s", g.effectiveDir)
	}
	if g.profit != -3 || len(ex.market) != 0 {
		t.Fatalf("profit=%v market=%v", g.profit, ex.market)
	}
	g.EmergencyClose("test")
	if g.SetDirection("both", false) == nil {
		t.Fatal("changed a stopped grid")
	}
}

func TestSetDirectionAsksBeforeClosing(t *testing.T) {
	ex := newFake(100)
	g := startGrid(t, ex, nil)
	ex.hold(exchange.Sell, 2, 100)
	before := len(ex.live)
	if err := g.SetDirection("long", false); !errors.Is(err, ErrOppositePosition) {
		t.Fatal(err)
	}
	if g.direction != DirBoth || len(ex.live) != before || len(ex.market) != 0 {
		t.Fatal("something changed without consent")
	}
	if err := g.SetDirection("short", false); err != nil { // same side: no question
		t.Fatal(err)
	}
	if err := g.SetDirection("long", true); err != nil {
		t.Fatal(err)
	}
	if len(ex.market) != 1 || ex.market[0].Side != exchange.Buy || ex.market[0].Amount != 2 || !ex.market[0].ReduceOnly {
		t.Fatalf("%+v", ex.market)
	}
	if g.effectiveDir != DirLong {
		t.Fatal(g.effectiveDir)
	}
}

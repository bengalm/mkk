package repository

import (
	"path/filepath"
	"testing"
	"time"

	"github.com/bengalm/mkk/pkg/exchange"
)

func open(t *testing.T) *Repository {
	t.Helper()
	r, err := New(filepath.Join(t.TempDir(), "t.db"))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { r.Close() })
	return r
}

func TestEquityIsThinnedPerAccount(t *testing.T) {
	r, now := open(t), time.Now()
	for i := 0; i < 600; i++ {
		if err := r.SaveEquity("live", now.Add(-time.Duration(i)*time.Minute), 1000-float64(i)); err != nil {
			t.Fatal(err)
		}
	}
	if err := r.SaveEquity("demo", now, 5); err != nil {
		t.Fatal(err)
	}
	got, err := r.GetEquity("live", now.Add(-10*time.Hour), 100)
	if err != nil || len(got) < 95 || len(got) > 105 {
		t.Fatalf("%d points, %v", len(got), err)
	}
	if last := got[len(got)-1]; last.Equity != 1000 || last.Time != now.Unix() {
		t.Fatalf("last %+v", last)
	}
	for i := 1; i < len(got); i++ {
		if got[i].Time <= got[i-1].Time {
			t.Fatal("not in order")
		}
	}
}

func TestDailyPnL(t *testing.T) {
	r := open(t)
	n := time.Now()
	early := time.Date(n.Year(), n.Month(), n.Day(), 0, 0, 0, 1e6, time.Local) // yesterday in UTC, east of Greenwich
	for i, pnl := range []float64{0, 3, -1, 2} {
		tr := exchange.Trade{ID: string(rune('a' + i)), Pair: "P", Timestamp: early}
		if err := r.SaveTrade(&tr, pnl, -0.5, "grid_fill", "grid"); err != nil {
			t.Fatal(err)
		}
	}
	got, err := r.GetPnLSummary(30)
	if err != nil || len(got) != 1 {
		t.Fatal(got, err)
	}
	d := got[0]
	if d["date"] != n.Format("2006-01-02") || d["net_pnl"] != 2.0 || d["closes"] != 3 || int(d["win_rate"].(float64)) != 66 {
		t.Fatalf("%+v", d)
	}
}

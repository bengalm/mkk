package gridmgr

import (
	"context"
	"errors"
	"math"
	"strings"
	"testing"

	"github.com/bengalm/mkk/pkg/ai"
	"github.com/bengalm/mkk/pkg/datahub"
	"github.com/bengalm/mkk/pkg/exchange"
)

const ranked = `[{"symbol":"btc","name":"Bitcoin","current_price":50000},{"symbol":"sol","name":"Solana","current_price":60},{"symbol":"doge","name":"Dogecoin","current_price":0.05},
{"symbol":"a"},{"symbol":"b"},{"symbol":"c"},{"symbol":"d"},{"symbol":"e"},{"symbol":"f"},{"symbol":"g"}]`

// wavy is a fake whose BTC rallies while the others move sideways.
type wavy struct{ *fakeExchange }

func (w wavy) GetCandles(r exchange.CandleRequest) ([]exchange.Candle, error) {
	if r.Pair == doge {
		return nil, errors.New("down")
	}
	out := make([]exchange.Candle, r.Limit)
	at := func(i int) float64 {
		back := float64(r.Limit - i)
		if r.Pair == btc {
			return 50000 * math.Pow(0.998, back)
		}
		return 60 * (1 + 0.02*math.Sin(back*math.Pi/4))
	}
	for i := range out {
		a, b := at(i), at(i+1)
		out[i] = exchange.Candle{Open: a, Close: b, High: math.Max(a, b) * 1.001, Low: math.Min(a, b) * 0.999}
	}
	return out, nil
}

type fakeHub struct{ err error }

func (f fakeHub) Snapshot(_ context.Context, pair string) (datahub.Snapshot, error) {
	c := &datahub.Cluster{Center: 57, Notional: 9, Dist: 0.05}
	return datahub.Snapshot{Liq: &datahub.LiqMap{Price: 60, NearestLong: c}}, f.err
}

func TestScreenRanksCandidates(t *testing.T) {
	ranking(t, ranked)
	m := New(Options{Exchange: wavy{newFake()}, Hub: fakeHub{}})
	v, err := m.Screen()
	if err != nil || len(v.Rows) != 3 || v.At == nil || v.Busy {
		t.Fatalf("%+v %v", v, err)
	}
	if v.Rows[0].Pair != sol || v.Rows[0].LongLiq == nil || v.Rows[1].Pair != btc || v.Rows[1].Verdict != "poor" || v.Rows[2].Error == "" {
		t.Fatalf("%+v", v.Rows)
	}
	if _, err := m.Screen(); err == nil {
		t.Fatal("no pause between screenings")
	}

	m = New(Options{Exchange: wavy{newFake()}, Hub: fakeHub{errors.New("offline")}})
	if v, err = m.Screen(); err != nil || !strings.Contains(v.HubError, "offline") || v.Rows[0].Result == nil {
		t.Fatalf("a datahub failure must not stop the screening: %+v %v", v, err)
	}
}

func TestRecommend(t *testing.T) {
	ranking(t, ranked)
	ex, a := wavy{newFake()}, &fakeAnalyst{}
	m := New(Options{Exchange: ex, Analyst: a, Hub: fakeHub{}})
	ctx := context.Background()
	base, err := m.Recommend(ctx, sol, false)
	if err != nil || base.Source != "market" || a.calls() != 0 {
		t.Fatalf("%+v %v", base, err)
	}
	set := Settings{Pair: sol, Direction: base.Direction, MarginUSDT: 100, Leverage: base.Leverage, SpacingPct: base.SpacingPct, Levels: base.Levels, MaxLossPct: base.MaxLossPct}
	if err := set.validate(); err != nil {
		t.Fatal(err)
	}
	a.suggestion = ai.Suggestion{Direction: "long", SpacingPct: 0.01, Levels: 500, Leverage: 100, Reason: "r"}
	rec, err := m.Recommend(ctx, sol, true)
	if err != nil || rec.Source != "ai" || rec.Direction != "long" || rec.Leverage > base.Leverage || rec.SpacingPct < 0.3 || rec.Levels > 50 {
		t.Fatalf("the model's values must be bounded: %+v %v", rec, err)
	}
	if !strings.Contains(a.prompts[0], "清算区") {
		t.Fatal(a.prompts[0])
	}
	if len(ex.live) != 0 {
		t.Fatal("orders placed")
	}
	if _, err := m.Recommend(ctx, "XYZ-USDT-SWAP", false); err == nil {
		t.Fatal("unknown pair accepted")
	}
	if _, err := New(Options{Exchange: ex}).Recommend(ctx, sol, true); err == nil {
		t.Fatal("AI without a key")
	}
}

package screen

import (
	"math"
	"strings"
	"testing"

	"github.com/bengalm/mkk/pkg/datahub"
	"github.com/bengalm/mkk/pkg/exchange"
)

// market builds candles from a price path given per hour.
func market(path func(h int) float64) Input {
	bars := func(n, hours int) []exchange.Candle {
		out := make([]exchange.Candle, n)
		for i := range out {
			c := exchange.Candle{Open: path(i * hours), Close: path((i + 1) * hours), Low: math.Inf(1)}
			for h := i * hours; h <= (i+1)*hours; h++ {
				c.High, c.Low = math.Max(c.High, path(h)*1.001), math.Min(c.Low, path(h)*0.999)
			}
			out[i] = c
		}
		return out
	}
	hourly := bars(200, 1)
	last := hourly[199].Close
	f := 0.0001
	return Input{
		Hourly: hourly, FourH: bars(50, 4), CtVal: 1, ATRMult: 3, Funding: &f,
		Ticker: exchange.Ticker{Last: last, Bid: last * 0.99995, Ask: last * 1.00005, Volume24h: 1e8},
	}
}

func sideways(h int) float64 { return 100 * (1 + 0.02*math.Sin(float64(h)*2*math.Pi/8)) }
func rally(h int) float64 {
	return 100 * math.Pow(1.002, float64(h)) * (1 + 0.003*math.Sin(float64(h)))
}

func evaluate(t *testing.T, in Input) Result {
	t.Helper()
	r, err := Evaluate(in)
	if err != nil {
		t.Fatal(err)
	}
	p := r.Params
	if p.SpacingPct < minSpacing || p.SpacingPct > maxSpacing || p.Levels < minLevels || p.Levels > maxLevels || p.Levels%2 != 0 ||
		p.Leverage < 1 || p.Leverage > maxLeverage || p.MaxLossPct < 5 || p.MaxLossPct > 40 || p.StopLossPct > p.MaxLossPct {
		t.Fatalf("%+v", p)
	}
	if p.Leverage > 1 && p.StopLossPct > stopLossGoal {
		t.Fatalf("leverage too high: %+v", p)
	}
	return r
}

func TestSidewaysBeatsTrend(t *testing.T) {
	good, bad := evaluate(t, market(sideways)), evaluate(t, market(rally))
	if good.Verdict != "good" || good.Params.Direction != "auto" || good.RoundsPerDay < 2 {
		t.Errorf("sideways: %+v", good)
	}
	if bad.Verdict != "poor" || bad.Params.Direction != "auto" || !strings.Contains(strings.Join(bad.Reasons, ""), "单边") {
		t.Errorf("rally: %+v", bad)
	}
}

func TestFundingAndClustersCost(t *testing.T) {
	in := market(sideways)
	base := evaluate(t, in).Score
	high := 0.002
	in.Funding = &high
	if s := evaluate(t, in).Score; s != base-10 {
		t.Errorf("funding: %d -> %d", base, s)
	}
	in = market(sideways)
	price := in.Ticker.Last
	below := datahub.Cluster{Center: price * 0.97, Notional: 30, Dist: 0.03}
	in.Hub = &datahub.Snapshot{Liq: &datahub.LiqMap{Price: price, Long: []datahub.Cluster{below}, NearestLong: &below}}
	r := evaluate(t, in)
	if r.Score != base-10 || r.LongLiq == nil || r.ShortLiq != nil {
		t.Errorf("one-sided clusters: %d -> %+v", base, r)
	}
	in.Hub.Liq.Short = []datahub.Cluster{{Center: price * 1.03, Notional: 25}}
	if s := evaluate(t, in).Score; s != base {
		t.Errorf("balanced clusters: %d -> %d", base, s)
	}
}

func TestBadDataIsRefused(t *testing.T) {
	in := market(sideways)
	in.Hourly = in.Hourly[:100]
	if _, err := Evaluate(in); err == nil {
		t.Error("too few candles")
	}
	in = market(sideways)
	in.Hourly[150].Low = 0
	if _, err := Evaluate(in); err == nil {
		t.Error("broken candle")
	}
	in = market(func(int) float64 { return 100 })
	for i := range in.FourH {
		in.FourH[i].High, in.FourH[i].Low = 100, 100
	}
	if _, err := Evaluate(in); err == nil {
		t.Error("flat market")
	}
}

func TestRounds(t *testing.T) {
	var c []exchange.Candle
	for _, p := range []float64{100, 101.1, 99.9, 101.1, 99.9} {
		c = append(c, exchange.Candle{Close: p})
	}
	if n := rounds(c, 1); n != 2 {
		t.Fatal(n)
	}
}

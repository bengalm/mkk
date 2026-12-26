// Package screen judges how well a pair suits a grid right now, and which
// parameters fit it. It looks at recent prices only: it does not predict.
package screen

import (
	"fmt"
	"math"

	"github.com/bengalm/mkk/pkg/datahub"
	"github.com/bengalm/mkk/pkg/exchange"
)

const (
	// roundTripFee is what a buy and a sell cost together, in percent: the OKX
	// maker fee of 0.02% twice.
	roundTripFee = 0.04
	minSpacing   = 0.3 // percent; leaves most of a level's gain after fees
	maxSpacing   = 3.0
	minLevels    = 6
	maxLevels    = 30
	maxLeverage  = 3

	stopATR      = 1.5  // the grid's stop is this many ATR beyond its range
	stopLossGoal = 12.0 // percent of the margin to lose at most at the stop

	week = 7 * 24
)

// Input is the market data of one pair. Funding and Hub may be missing.
type Input struct {
	Hourly  []exchange.Candle // oldest first, a week or more
	FourH   []exchange.Candle // for the ATR the grid itself uses
	Ticker  exchange.Ticker
	CtVal   float64
	ATRMult float64  // half of the grid's range in ATR
	Funding *float64 // per settlement, 0.0001 = 0.01%
	Hub     *datahub.Snapshot
}

// Params are suggested grid settings.
type Params struct {
	Direction  string  `json:"direction"`
	SpacingPct float64 `json:"spacing_pct"`
	Levels     int     `json:"levels"`
	Leverage   int     `json:"leverage"`
	MaxLossPct float64 `json:"max_loss_pct"`
	// StopLossPct estimates the loss, in percent of the margin, if one side of the
	// grid fills completely and the price goes on to the stop.
	StopLossPct float64 `json:"stop_loss_pct"`
}

// Result is the judgement on one pair.
type Result struct {
	Score   int      `json:"score"`   // 0 to 100
	Verdict string   `json:"verdict"` // good, fair, poor
	Reasons []string `json:"reasons"`
	Params  Params   `json:"params"`

	Trend        float64  `json:"trend"`          // move of the last days against a random walk; 1 = as expected
	DailyRange   float64  `json:"daily_range"`    // average, percent
	RoundsPerDay float64  `json:"rounds_per_day"` // completed level pairs at the suggested spacing
	Funding      *float64 `json:"funding"`
	SpreadBp     float64  `json:"spread_bp"`
	VolumeUSD    float64  `json:"volume_usd"`

	LongLiq   *datahub.Cluster `json:"long_liq"`  // nearest below the price
	ShortLiq  *datahub.Cluster `json:"short_liq"` // nearest above it
	LongShort float64          `json:"long_short,omitempty"`

	ATRPct  float64 `json:"-"` // 4-hour ATR
	ATRMult float64 `json:"-"`
}

// Evaluate scores a pair.
func Evaluate(in Input) (Result, error) {
	var r Result
	price := in.Ticker.Last
	if len(in.Hourly) < week || len(in.FourH) < 20 || !(price > 0) {
		return r, fmt.Errorf("K 线不够，至少需要 7 天")
	}
	h := in.Hourly[len(in.Hourly)-week:]
	for _, c := range h {
		if !(c.Low > 0 && c.High >= c.Low && c.Close > 0) {
			return r, fmt.Errorf("K 线数据异常")
		}
	}
	r.ATRPct = atr(in.FourH, 14) / price * 100
	r.ATRMult = in.ATRMult
	if !(r.ATRPct > 0) {
		return r, fmt.Errorf("K 线没有波动")
	}
	for d := 0; d < 7; d++ {
		lo, hi := math.Inf(1), 0.0
		for _, c := range h[d*24 : (d+1)*24] {
			lo, hi = math.Min(lo, c.Low), math.Max(hi, c.High)
		}
		r.DailyRange += (hi - lo) / lo * 100 / 7
	}
	r.Trend = math.Max(drift(h[week-72:]), drift(h))
	r.Funding = in.Funding
	if in.Ticker.Bid > 0 && in.Ticker.Ask > in.Ticker.Bid {
		r.SpreadBp = (in.Ticker.Ask - in.Ticker.Bid) / price * 1e4
	}
	r.VolumeUSD = in.Ticker.Volume24h * in.CtVal * price

	r.Params = r.suggest(atr(h, 24) / price * 100)
	r.RoundsPerDay = rounds(h, r.Params.SpacingPct) / 7

	why := func(ok bool, format string, a ...interface{}) {
		if ok {
			r.Reasons = append(r.Reasons, fmt.Sprintf(format, a...))
		}
	}
	// Trend 40: the main way for a grid to lose
	score := 40 * fade(r.Trend, 0.5, 2)
	move := (h[week-1].Close/h[week-72].Open - 1) * 100
	why(r.Trend >= 1.5, "近期单边走势明显（3 天 %+.1f%%），容易打到止损", move)
	why(r.Trend < 0.8, "没有明显单边走势，近 3 天 %+.1f%%", move)
	// Back and forth 25: the way it earns
	score += 25 * (1 - fade(r.RoundsPerDay, 0.5, 4))
	why(true, "按 %.2f%% 间距，近 7 天每天约来回 %.1f 次", r.Params.SpacingPct, r.RoundsPerDay)
	// Volatility 15
	score += 15 * math.Min(1-fade(r.DailyRange, 1, 2.5), fade(r.DailyRange, 7, 14))
	why(r.DailyRange < 1.75, "波动太小（日均 %.1f%%），利润空间有限", r.DailyRange)
	why(r.DailyRange > 10, "波动太大（日均 %.1f%%）", r.DailyRange)
	// Funding 10; unknown counts half
	if in.Funding == nil {
		score += 5
	} else {
		score += 10 * fade(math.Abs(*in.Funding), 0.0002, 0.001)
		why(math.Abs(*in.Funding) >= 0.0005, "资金费率偏高（%+.3f%%）", *in.Funding*100)
	}
	// Liquidity 10
	score += 5*fade(r.SpreadBp, 2, 10) + 5*(1-fade(r.VolumeUSD, 5e6, 5e7))
	why(r.SpreadBp > 6, "买卖价差大（%.1f 个基点）", r.SpreadBp)
	why(r.VolumeUSD < 2e7, "成交额偏低（24 小时 %.0f 万美元）", r.VolumeUSD/1e4)

	if in.Hub != nil {
		score -= r.structure(in.Hub, price, why)
	}
	if r.Trend >= 2 { // no other strength makes up for a one-way market
		score = math.Min(score, 45)
	}
	r.Score = int(math.Round(math.Max(0, math.Min(100, score))))
	switch {
	case r.Score >= 70:
		r.Verdict = "good"
	case r.Score >= 50:
		r.Verdict = "fair"
	default:
		r.Verdict = "poor"
	}
	return r, nil
}

// structure returns the points to take off for what datahub shows.
func (r *Result) structure(s *datahub.Snapshot, price float64, why func(bool, string, ...interface{})) (off float64) {
	if q := s.Liq; q != nil {
		r.LongLiq, r.ShortLiq = q.NearestLong, q.NearestShort
		// Liquidations push the price on. Clusters mostly on one side and within
		// the grid's reach make a one-way move through it more likely.
		reach := r.ATRPct * (r.ATRMult + stopATR) / 100
		below, above := near(q.Long, price, reach), near(q.Short, price, reach)
		if big, small := math.Max(below, above), math.Min(below, above); big > 0 && big >= 3*small {
			off += 10
			why(below > above, "下方清算密集（约 %.1f 百万美元，估算），跌破可能加速", below)
			why(above > below, "上方清算密集（约 %.1f 百万美元，估算），突破可能加速", above)
		}
	}
	if k := s.Market; k != nil {
		r.LongShort = k.LongShort
		if k.LongShort >= 3 || k.LongShort > 0 && k.LongShort <= 0.5 {
			off += 5
			why(true, "多空人数比失衡（%.2f）", k.LongShort)
		}
		if math.Abs(k.OI.Chg15m) >= 3 {
			off += 5
			why(true, "持仓量 15 分钟变化 %+.1f%%，行情可能正在启动", k.OI.Chg15m)
		}
	}
	return off
}

func near(list []datahub.Cluster, price, reach float64) (sum float64) {
	for _, c := range list {
		if math.Abs(c.Center-price)/price <= reach {
			sum += c.Notional
		}
	}
	return sum
}

// suggest derives the settings from volatility.
func (r *Result) suggest(hourATR float64) Params {
	// auto runs both ways while there is no trend, so it covers sideways markets too
	p := Params{Direction: "auto"}
	// A level apart by about one hour's movement fills several times a day
	p.SpacingPct = math.Round(clamp(hourATR, minSpacing, maxSpacing)*20) / 20
	// The grid places nothing outside its range, so more levels would lie idle
	p.Levels = int(clamp(2*math.Floor(r.ATRPct*r.ATRMult/p.SpacingPct), minLevels, maxLevels))
	p.Leverage = maxLeverage
	for p.Leverage > 1 && r.StopLoss(p) > stopLossGoal {
		p.Leverage--
	}
	r.Finish(&p)
	return p
}

// Finish sets the loss limit and the estimate for changed parameters. The limit
// is a little beyond the stop, so that the stop decides, and never below 5%.
func (r *Result) Finish(p *Params) {
	loss := r.StopLoss(*p)
	p.StopLossPct = math.Round(loss*10) / 10
	p.MaxLossPct = clamp(math.Ceil(loss*1.25), 5, 40)
}

// StopLoss estimates the loss at the stop in percent of the margin.
func (r *Result) StopLoss(p Params) float64 {
	half := float64(p.Levels / 2)
	reach := r.ATRPct * r.ATRMult
	filled := math.Min(half, math.Floor(reach/p.SpacingPct)) // levels on one side
	entry := p.SpacingPct * (filled + 1) / 2                 // their average distance
	return float64(p.Leverage) * filled / (2*half + 1) * (reach + r.ATRPct*stopATR - entry + roundTripFee)
}

// drift compares the net move with that of a random walk of the same volatility.
func drift(c []exchange.Candle) float64 {
	var sq float64
	for i := 1; i < len(c); i++ {
		d := math.Log(c[i].Close / c[i-1].Close)
		sq += d * d
	}
	if sq == 0 {
		return 0
	}
	return math.Abs(math.Log(c[len(c)-1].Close/c[0].Close)) / math.Sqrt(sq)
}

// rounds counts how often the price went a level one way and then back. Hourly
// closes miss faster moves, so it is a low estimate.
func rounds(c []exchange.Candle, spacing float64) float64 {
	step := math.Log(1 + spacing/100)
	level, last, turns := math.Log(c[0].Close), 0, 0
	for _, k := range c {
		p := math.Log(k.Close)
		for math.Abs(p-level) >= step {
			dir := 1
			if p < level {
				dir = -1
			}
			level += float64(dir) * step
			if last == -dir {
				turns++
				last = 0 // the pair is complete
			} else {
				last = dir
			}
		}
	}
	return float64(turns)
}

func atr(c []exchange.Candle, period int) float64 {
	var sum float64
	for i := len(c) - period; i < len(c); i++ {
		prev := c[i-1].Close
		sum += math.Max(c[i].High, prev) - math.Min(c[i].Low, prev)
	}
	return sum / float64(period)
}

// fade is 1 up to a, 0 from b on, and linear between.
func fade(v, a, b float64) float64 { return clamp((b-v)/(b-a), 0, 1) }

func clamp(v, lo, hi float64) float64 { return math.Max(lo, math.Min(hi, v)) }

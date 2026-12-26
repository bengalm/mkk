package gridmgr

import (
	"context"
	"errors"
	"fmt"
	"math"
	"sort"
	"strings"
	"sync"
	"time"

	"github.com/bengalm/mkk/pkg/ai"
	"github.com/bengalm/mkk/pkg/datahub"
	"github.com/bengalm/mkk/pkg/exchange"
	"github.com/bengalm/mkk/pkg/screen"
	"github.com/bengalm/mkk/pkg/strategy"
	"github.com/rs/zerolog/log"
)

const (
	screenWorkers = 3 // pairs at once, within the request limits of OKX
	screenPause   = 30 * time.Second
)

// Hub supplies liquidation levels and order book data.
type Hub interface {
	Snapshot(ctx context.Context, pair string) (datahub.Snapshot, error)
}

// ScreenRow is the judgement on one candidate.
type ScreenRow struct {
	Candidate
	*screen.Result
	Running bool   `json:"running"` // the pair already has a grid
	Error   string `json:"error,omitempty"`
}

// ScreenView is the last screening, best pair first.
type ScreenView struct {
	At       *time.Time  `json:"at"` // nil = never
	Busy     bool        `json:"busy"`
	Rows     []ScreenRow `json:"rows"`
	Hub      bool        `json:"hub"` // a datahub is configured
	HubError string      `json:"hub_error,omitempty"`
}

type screening struct {
	mu   sync.Mutex
	view ScreenView
}

// Screening returns the last result.
func (m *Manager) Screening() ScreenView {
	m.screen.mu.Lock()
	defer m.screen.mu.Unlock()
	v := m.screen.view
	v.Hub = m.opt.Hub != nil
	if v.Rows == nil {
		v.Rows = []ScreenRow{}
	}
	return v
}

// Screen judges all candidates. It runs only when asked to.
func (m *Manager) Screen() (ScreenView, error) {
	m.screen.mu.Lock()
	last := m.screen.view
	if last.Busy {
		m.screen.mu.Unlock()
		return last, errors.New("正在评分，请稍候")
	}
	if last.At != nil && time.Since(*last.At) < screenPause {
		m.screen.mu.Unlock()
		return last, errors.New("刚刚评过分，请 30 秒后再试")
	}
	m.screen.view.Busy = true
	m.screen.mu.Unlock()

	rows, hubErr, err := m.screenAll()

	m.screen.mu.Lock()
	m.screen.view.Busy = false
	if err == nil {
		now := time.Now()
		m.screen.view = ScreenView{At: &now, Rows: rows, HubError: hubErr}
	}
	m.screen.mu.Unlock()
	return m.Screening(), err
}

func (m *Manager) screenAll() (rows []ScreenRow, hubErr string, err error) {
	list, _, err := m.Candidates()
	if err != nil {
		return nil, "", err
	}
	// Not the browser's context: leaving the page must not waste the work
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Minute)
	defer cancel()

	rows = make([]ScreenRow, len(list))
	hubErrs := make([]error, len(list))
	slots := make(chan struct{}, screenWorkers)
	var wg sync.WaitGroup
	for i, c := range list {
		wg.Add(1)
		go func() {
			defer wg.Done()
			slots <- struct{}{}
			defer func() { <-slots }()
			row := ScreenRow{Candidate: c}
			res, hubErr, err := m.judge(ctx, c.Pair)
			if err != nil {
				row.Error = err.Error()
			} else {
				row.Result = &res
			}
			rows[i], hubErrs[i] = row, hubErr
		}()
	}
	wg.Wait()

	m.mu.Lock()
	for i := range rows {
		s := m.slots[rows[i].Pair]
		rows[i].Running = s != nil && !s.halted
	}
	m.mu.Unlock()
	failed := 0
	for i, e := range hubErrs {
		if e != nil {
			failed++
			hubErr = e.Error()
			log.Warn().Err(e).Str("pair", rows[i].Pair).Msg("datahub not used for screening")
		}
	}
	if failed > 0 {
		hubErr = fmt.Sprintf("%d 个币没有用上清算数据：%s", failed, hubErr)
	}
	sort.SliceStable(rows, func(i, j int) bool {
		a, b := rows[i].Result, rows[j].Result
		if a == nil || b == nil {
			return a != nil
		}
		return a.Score > b.Score
	})
	return rows, hubErr, nil
}

// judge collects the data of one pair and scores it. The datahub is optional: its
// failure is reported apart.
func (m *Manager) judge(ctx context.Context, pair string) (res screen.Result, hubErr, err error) {
	ex := m.opt.Exchange
	in := screen.Input{ATRMult: strategy.GetFloatParam(m.opt.Config, "atr_mult", 3)}
	swaps, err := m.swaps()
	if err != nil {
		return res, nil, err
	}
	in.CtVal = swaps[pair].CtVal
	ticker, err := ex.GetTicker(pair)
	if err != nil {
		return res, nil, fmt.Errorf("获取价格失败: %w", err)
	}
	in.Ticker = *ticker
	if in.Hourly, err = ex.GetCandles(exchange.CandleRequest{Pair: pair, Timeframe: "1H", Limit: 200}); err != nil {
		return res, nil, fmt.Errorf("获取 K 线失败: %w", err)
	}
	if in.FourH, err = ex.GetCandles(exchange.CandleRequest{Pair: pair, Timeframe: "4H", Limit: 50}); err != nil {
		return res, nil, fmt.Errorf("获取 K 线失败: %w", err)
	}
	if f, ok := ex.(interface{ FundingRate(string) (float64, error) }); ok {
		if rate, err := f.FundingRate(pair); err == nil {
			in.Funding = &rate
		} else {
			log.Warn().Err(err).Str("pair", pair).Msg("Funding rate unavailable")
		}
	}
	if m.opt.Hub != nil {
		var snap datahub.Snapshot
		if snap, hubErr = m.opt.Hub.Snapshot(ctx, pair); hubErr == nil {
			in.Hub = &snap
		}
	}
	res, err = screen.Evaluate(in)
	return res, hubErr, err
}

// Recommendation suggests settings for a new grid.
type Recommendation struct {
	screen.Params
	Source  string   `json:"source"` // market or ai
	Reasons []string `json:"reasons"`
	Verdict string   `json:"verdict"`
	Score   int      `json:"score"`
}

// Recommend suggests settings for a pair from its recent prices, or with ai set
// from the model's view of them. Nothing is started.
func (m *Manager) Recommend(ctx context.Context, pair string, useAI bool) (Recommendation, error) {
	var none Recommendation
	if useAI && m.opt.Analyst == nil {
		return none, errAIOff
	}
	if ok, err := m.isCandidate(pair); err != nil {
		return none, err
	} else if !ok {
		return none, fmt.Errorf("%s 不在可选列表里", pair)
	}
	res, hubErr, err := m.judge(ctx, pair)
	if err != nil {
		return none, err
	}
	rec := Recommendation{Params: res.Params, Source: "market", Reasons: res.Reasons, Verdict: res.Verdict, Score: res.Score}
	if !useAI {
		return rec, nil
	}

	if !m.askMu.TryLock() {
		return none, errors.New("AI 正在处理另一个请求，请稍后再试")
	}
	defer m.askMu.Unlock()
	data, err := m.describe(pair, nil)
	if err != nil {
		return none, err
	}
	s, err := m.opt.Analyst.Suggest(ctx, data+facts(res, hubErr))
	if err != nil {
		return none, err
	}
	rec.Params = bound(s, res)
	rec.Source, rec.Reasons = "ai", []string{s.Reason}
	return rec, nil
}

// facts describes the screening result for the model.
func facts(r screen.Result, hubErr error) string {
	var b strings.Builder
	p := r.Params
	fmt.Fprintf(&b, "\n[统计] 评分 %d/100；日均波动 %.2f%%；4 小时 ATR %.2f%%；趋势强度 %.2f（1 = 随机游走水平）\n", r.Score, r.DailyRange, r.ATRPct, r.Trend)
	if r.Funding != nil {
		fmt.Fprintf(&b, "资金费率 %+.4f%%\n", *r.Funding*100)
	}
	if hubErr == nil {
		for _, c := range []struct {
			name string
			c    *datahub.Cluster
		}{{"下方最近多单清算区", r.LongLiq}, {"上方最近空单清算区", r.ShortLiq}} {
			if c.c != nil {
				fmt.Fprintf(&b, "%s（模型估算）: %.6g，距现价 %.2f%%，约 %.1f 百万美元\n", c.name, c.c.Center, c.c.Dist*100, c.c.Notional)
			}
		}
		if r.LongShort > 0 {
			fmt.Fprintf(&b, "多空账户比 %.2f\n", r.LongShort)
		}
	}
	fmt.Fprintf(&b, "程序按波动率算出的参数: direction=%s spacing_pct=%.2f levels=%d leverage=%d\n", p.Direction, p.SpacingPct, p.Levels, p.Leverage)
	return b.String()
}

// bound keeps the model's settings near the calculated ones: at most the same
// leverage, and a spacing and level count within a factor of two.
func bound(s ai.Suggestion, r screen.Result) screen.Params {
	base := r.Params
	p := screen.Params{Direction: s.Direction}
	p.SpacingPct = math.Round(math.Max(0.3, math.Min(base.SpacingPct*2, math.Max(base.SpacingPct/2, s.SpacingPct)))*100) / 100
	p.Levels = max(4, min(50, base.Levels*2, max(base.Levels/2, s.Levels)))
	p.Leverage = max(1, min(base.Leverage, s.Leverage))
	r.Finish(&p)
	return p
}

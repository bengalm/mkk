package gridmgr

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"sort"
	"strings"
	"time"

	"github.com/bengalm/mkk/pkg/ai"
	"github.com/bengalm/mkk/pkg/exchange"
	"github.com/bengalm/mkk/pkg/indicator"
	"github.com/bengalm/mkk/pkg/strategy/grid"
	"github.com/rs/zerolog/log"
)

const (
	defaultAIMinutes = 60
	minAIMinutes     = 15
	maxAIMinutes     = 12 * 60

	aiRetry = 5 * time.Minute  // after a failure
	aiAlert = 3                // failures in a row before the user is told
	aiPause = 30 * time.Second // between requests asked for by hand
)

var errAIOff = errors.New("还没有配置 AI：请在 config.yaml 填写 ai 部分后重启")

// Analyst judges the trend from market data.
type Analyst interface {
	Analyze(ctx context.Context, prompt string) (ai.Trend, error)
	Suggest(ctx context.Context, prompt string) (ai.Suggestion, error)
	Model() string
}

// advice is what is known about one pair.
type advice struct {
	signal *grid.AISignal
	tried  time.Time
	next   time.Time
	busy   bool
	err    string
}

// AdviceView is the advice for one running grid with automatic direction.
type AdviceView struct {
	Pair   string         `json:"pair"`
	Signal *grid.AISignal `json:"signal"`
	Fresh  bool           `json:"fresh"` // false = the built-in trend detection decides
	Next   *time.Time     `json:"next"`
	Busy   bool           `json:"busy"`
	Error  string         `json:"error,omitempty"`
}

// AIView describes the AI trend for the dashboard.
type AIView struct {
	Configured  bool         `json:"configured"`
	Model       string       `json:"model,omitempty"`
	IntervalMin int          `json:"interval_min"` // 0 = off
	Pairs       []AdviceView `json:"pairs"`
}

func (m *Manager) signalPath(pair string) string {
	return m.path("ai_signal_direct_" + pair + ".json")
}

// autoGrids returns the running grids that follow the trend.
func (m *Manager) autoGrids() map[string]*runner {
	m.mu.Lock()
	defer m.mu.Unlock()
	out := make(map[string]*runner)
	for pair, s := range m.slots {
		if s.run != nil && !s.busy && !s.halted && s.set.Direction == "auto" {
			out[pair] = s.run
		}
	}
	return out
}

// adviceFor returns the entry of a pair, reading the last signal from disk the
// first time, so that a restart costs no request. Callers hold aiMu.
func (m *Manager) adviceFor(pair string) *advice {
	a := m.advice[pair]
	if a == nil {
		a = &advice{}
		m.advice[pair] = a
		var sig grid.AISignal
		if data, err := os.ReadFile(m.signalPath(pair)); err == nil && json.Unmarshal(data, &sig) == nil && sig.Fresh() {
			a.signal = &sig
			a.tried, _ = time.Parse(time.RFC3339, sig.Timestamp)
		}
		m.schedule(a)
	}
	return a
}

// schedule sets the next request after a success or a change of the interval.
// It never leaves a gap in which the signal has expired, because the grid would
// change direction for that time. Callers hold aiMu.
func (m *Manager) schedule(a *advice) {
	if a.signal == nil {
		a.next = time.Now()
		return
	}
	a.next = a.tried.Add(time.Duration(m.aiMinutes) * time.Minute)
	if exp, err := time.Parse(time.RFC3339, a.signal.Expires); err == nil && exp.Before(a.next) {
		a.next = exp
	}
}

// advise asks for the trend of each grid when it is due, one at a time: the
// providers limit parallel requests.
func (m *Manager) advise(ctx context.Context) {
	t := time.NewTicker(m.aiTick)
	defer t.Stop()
	failures := 0 // in a row, over all pairs: they share the provider
	for {
		for pair, r := range m.autoGrids() {
			m.aiMu.Lock()
			a := m.adviceFor(pair)
			due := m.aiMinutes > 0 && !time.Now().Before(a.next)
			a.busy = due
			m.aiMu.Unlock()
			if !due {
				continue
			}
			sig, err := m.ask(ctx, pair, a)
			if ctx.Err() != nil {
				return
			}
			m.aiMu.Lock()
			a.busy, a.tried = false, time.Now()
			if err != nil {
				a.err, a.next = err.Error(), time.Now().Add(m.aiRetry)
			} else {
				a.err, a.signal = "", sig
				m.schedule(a)
			}
			m.aiMu.Unlock()
			if err != nil {
				log.Warn().Err(err).Str("pair", pair).Msg("AI trend request failed, will retry")
				if errors.Is(err, errAIStopped) {
					continue
				}
				if failures++; failures == aiAlert {
					m.notify(fmt.Sprintf("⚠️ AI 趋势连续 %d 次请求失败：%v。会继续重试；现有判断过期后，网格改用内置趋势判断。", failures, err))
				}
				continue
			}
			if failures >= aiAlert {
				m.notify("✅ AI 趋势请求已恢复正常。")
			}
			failures = 0
			r.grid.ReloadSignal()
			m.dropViews()
		}
		select {
		case <-ctx.Done():
			return
		case <-t.C:
		}
	}
}

// ask gets a signal and stores it where the grid reads it.
func (m *Manager) ask(ctx context.Context, pair string, a *advice) (*grid.AISignal, error) {
	m.aiMu.Lock()
	last := a.signal
	m.aiMu.Unlock()
	prompt, err := m.describe(pair, last)
	if err != nil {
		return nil, err
	}
	m.askMu.Lock()
	trend, err := m.opt.Analyst.Analyze(ctx, prompt)
	m.askMu.Unlock()
	if err != nil {
		return nil, err
	}
	m.aiMu.Lock()
	minutes := m.aiMinutes
	m.aiMu.Unlock()
	if minutes == 0 {
		return nil, errAIStopped
	}
	now := time.Now().UTC()
	// Valid for two intervals and a bit, so one failed request changes nothing
	valid := 2*time.Duration(minutes)*time.Minute + 2*aiRetry
	sig := &grid.AISignal{
		Direction: trend.Direction, Confidence: trend.Confidence, Reason: trend.Reason,
		Timestamp: now.Format(time.RFC3339), Expires: now.Add(valid).Format(time.RFC3339),
	}
	data, err := json.MarshalIndent(sig, "", "  ")
	if err != nil {
		return nil, err
	}
	tmp := m.signalPath(pair) + ".tmp"
	if err := os.WriteFile(tmp, data, 0o600); err != nil {
		return nil, fmt.Errorf("保存信号失败: %w", err)
	}
	if err := os.Rename(tmp, m.signalPath(pair)); err != nil {
		return nil, fmt.Errorf("保存信号失败: %w", err)
	}
	log.Info().Str("pair", pair).Str("direction", sig.Direction).Float64("confidence", sig.Confidence).Msg("AI trend received")
	return sig, nil
}

// describe writes the market data for the model. It holds nothing about the
// account: no balance, position or orders.
func (m *Manager) describe(pair string, last *grid.AISignal) (string, error) {
	var b strings.Builder
	fmt.Fprintf(&b, "交易对: %s\n时间: %s\n", pair, time.Now().UTC().Format("2006-01-02 15:04 UTC"))
	if last != nil && last.Fresh() {
		fmt.Fprintf(&b, "上次判断: %s，把握 %.2f，时间 %s\n", last.Direction, last.Confidence, last.Timestamp)
	}
	for _, f := range []struct {
		timeframe string
		rows      int
	}{{"1D", 20}, {"4H", 30}, {"1H", 36}} {
		candles, err := m.opt.Exchange.GetCandles(exchange.CandleRequest{Pair: pair, Timeframe: f.timeframe, Limit: 250})
		if err != nil {
			return "", fmt.Errorf("获取 %s K 线失败: %w", f.timeframe, err)
		}
		n := len(candles)
		if n < 30 {
			return "", fmt.Errorf("%s K 线只有 %d 根，不够分析", f.timeframe, n)
		}
		highs, lows, closes := make([]float64, n), make([]float64, n), make([]float64, n)
		for i, c := range candles {
			highs[i], lows[i], closes[i] = c.High, c.Low, c.Close
		}
		fmt.Fprintf(&b, "\n[%s] 指标:", f.timeframe)
		for _, p := range []int{20, 50, 200} {
			if n >= p {
				fmt.Fprintf(&b, " EMA%d=%.6g", p, last1(indicator.EMA(closes, p)))
			}
		}
		fmt.Fprintf(&b, " RSI14=%.1f ATR14=%.6g\n", last1(indicator.RSI(closes, 14)), last1(indicator.ATR(highs, lows, closes, 14)))
		b.WriteString("时间(UTC),开,高,低,收,量（从旧到新，最后一根未收盘）\n")
		for _, c := range candles[max(0, n-f.rows):] {
			fmt.Fprintf(&b, "%s,%.6g,%.6g,%.6g,%.6g,%.4g\n", c.Timestamp.UTC().Format("01-02 15:04"), c.Open, c.High, c.Low, c.Close, c.Volume)
		}
	}
	return b.String(), nil
}

func last1(v []float64) float64 {
	if len(v) == 0 {
		return 0
	}
	return v[len(v)-1]
}

// AI describes the state of the AI trend.
func (m *Manager) AI() AIView {
	if m.opt.Analyst == nil {
		return AIView{Pairs: []AdviceView{}}
	}
	grids := m.autoGrids()
	m.aiMu.Lock()
	defer m.aiMu.Unlock()
	v := AIView{Configured: true, Model: m.opt.Analyst.Model(), IntervalMin: m.aiMinutes, Pairs: []AdviceView{}}
	for pair := range grids {
		a := m.adviceFor(pair)
		p := AdviceView{Pair: pair, Signal: a.signal, Fresh: a.signal != nil && a.signal.Fresh(), Busy: a.busy, Error: a.err}
		if m.aiMinutes > 0 {
			next := a.next
			p.Next = &next
		}
		v.Pairs = append(v.Pairs, p)
	}
	sort.Slice(v.Pairs, func(i, j int) bool { return v.Pairs[i].Pair < v.Pairs[j].Pair })
	return v
}

// SetAIInterval changes how often the trend is requested; 0 turns it off.
func (m *Manager) SetAIInterval(minutes int) error {
	if m.opt.Analyst == nil {
		return errAIOff
	}
	if err := checkAIMinutes(minutes); err != nil {
		return err
	}
	m.aiMu.Lock()
	m.aiMinutes = minutes
	for _, a := range m.advice {
		if a.err == "" { // a failed request keeps its retry time
			m.schedule(a)
		}
	}
	m.aiMu.Unlock()
	m.mu.Lock()
	defer m.mu.Unlock()
	m.savedAI = &minutes
	m.save()
	return nil
}

func checkAIMinutes(minutes int) error {
	if minutes != 0 && (minutes < minAIMinutes || minutes > maxAIMinutes) {
		return fmt.Errorf("AI 请求间隔必须在 %d 到 %d 分钟之间，0 表示关闭", minAIMinutes, maxAIMinutes)
	}
	return nil
}

// AskNow requests the trend of all grids without waiting for the interval.
func (m *Manager) AskNow() error {
	if m.opt.Analyst == nil {
		return errAIOff
	}
	grids := m.autoGrids()
	if len(grids) == 0 {
		return errors.New("没有方向为“自动判断”的运行中网格")
	}
	m.aiMu.Lock()
	defer m.aiMu.Unlock()
	if m.aiMinutes == 0 {
		return errors.New("AI 分析已关闭，请先选择间隔")
	}
	asked := false
	for pair := range grids {
		if a := m.adviceFor(pair); !a.busy && time.Since(a.tried) > aiPause {
			a.next, asked = time.Now(), true
		}
	}
	if !asked {
		return errors.New("刚刚请求过，请稍后再试")
	}
	return nil
}

// Package gridmgr runs grids on several pairs at once and lets the dashboard
// start and stop them.
package gridmgr

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"sync"
	"time"

	"github.com/bengalm/mkk/pkg/exchange"
	"github.com/bengalm/mkk/pkg/strategy"
	"github.com/bengalm/mkk/pkg/strategy/grid"
	"github.com/rs/zerolog/log"
)

const (
	retryInterval = 30 * time.Second
	viewTTL       = 3 * time.Second

	// maxMarginShare caps the margin of all grids together, as a share of equity.
	maxMarginShare = 0.9
)

// ErrPositionExists means the pair already holds a position, which the grid
// would take over. The caller has to agree to that.
var ErrPositionExists = errors.New("该交易对已有持仓，启动后网格会接管它（包括止损和平仓）")

// Settings are the parameters of one grid that can be chosen on the dashboard.
type Settings struct {
	Pair       string  `json:"pair"`
	Direction  string  `json:"direction"` // auto, both, long, short
	MarginUSDT float64 `json:"margin_usdt"`
	Leverage   int     `json:"leverage"`
	SpacingPct float64 `json:"spacing_pct"`
	Levels     int     `json:"levels"`
	MaxLossPct float64 `json:"max_loss_pct"` // % of MarginUSDT at which this grid closes
}

func (s Settings) validate() error {
	switch s.Direction {
	case "auto", "both", "long", "short":
	default:
		return fmt.Errorf("方向无效: %q", s.Direction)
	}
	// Written so that NaN fails too
	if !(s.MarginUSDT > 0 && s.MarginUSDT <= 1e7) {
		return errors.New("投入金额必须大于 0")
	}
	if !(s.MaxLossPct >= 1 && s.MaxLossPct <= 100) {
		return errors.New("亏损上限必须在投入的 1% 到 100% 之间")
	}
	if s.Leverage < 1 || s.Leverage > 20 {
		return errors.New("杠杆必须在 1 到 20 之间")
	}
	if !(s.SpacingPct >= 0.2 && s.SpacingPct <= 10) {
		return errors.New("网格间距必须在 0.2% 到 10% 之间")
	}
	if s.Levels < 4 || s.Levels > 50 {
		return errors.New("网格数量必须在 4 到 50 之间")
	}
	return nil
}

// Engine is the part of trader.Engine used here.
type Engine interface {
	AddStrategy(s strategy.Strategy, config map[string]interface{}) error
	RemoveStrategy(s strategy.Strategy)
	IsRunning() bool
}

// Options configure a Manager.
type Options struct {
	Exchange exchange.Exchange
	Engine   Engine
	Config   map[string]interface{} // the grid section of config.yaml
	Dir      string                 // where state files are kept
	Testnet  bool
	OnFill   func(exchange.Trade) // called once per fill, on any pair
	Notify   func(string)         // optional, for messages to the user

	// MaxDailyLoss ends all grids for the day once they realized this loss
	// together, in USDT after fees; 0 = off.
	MaxDailyLoss float64

	// Analyst, if set, replaces the signal files for grids with direction auto.
	Analyst   Analyst
	Hub       Hub // optional, for screening
	AIMinutes int // interval until one is chosen on the dashboard; 0 = default
}

// slot is one pair on the dashboard, running or not.
type slot struct {
	set        Settings
	fromConfig bool // runs with the parameters of config.yaml
	halted     bool // ended itself, for example by stop-loss
	byDaily    bool // halted by the daily loss limit
	busy       bool // being started or stopped
	err        string
	run        *runner
}

// View is a slot as shown on the dashboard.
type View struct {
	Settings
	FromConfig bool                   `json:"from_config"`
	Status     string                 `json:"status"` // running, paused, busy, closing, halted, error
	Error      string                 `json:"error,omitempty"`
	Stats      map[string]interface{} `json:"stats,omitempty"`
}

// Manager owns the running grids.
type Manager struct {
	opt        Options
	configPair string
	timeframe  string

	mu        sync.Mutex // guards the fields below; never held during requests
	slots     map[string]*slot
	configOff string // the config.yaml pair, if it was stopped on the dashboard

	viewMu sync.Mutex
	views  []View
	viewAt time.Time

	market market
	charts charts
	daily  daily

	screen screening
	askMu  sync.Mutex // held during a request to the model

	savedAI *int // interval chosen on the dashboard, guarded by mu

	aiMu      sync.Mutex // guards the fields below; may be taken while holding mu, never the other way round
	aiMinutes int
	advice    map[string]*advice

	aiTick, aiRetry time.Duration // shorter in tests
}

// savedState is the content of grids.json.
type savedState struct {
	Grids     []savedGrid `json:"grids"`
	ConfigOff string      `json:"config_off,omitempty"`
	AIMinutes *int        `json:"ai_interval_min,omitempty"`
	// ConfigHalted: the daily loss limit ended the config.yaml grid. Unlike after
	// a stop-loss, a restart must not start it again.
	ConfigHalted bool `json:"config_halted,omitempty"`
}

type savedGrid struct {
	Settings
	Halted bool `json:"halted"`
}

// New creates a Manager. Nothing trades until Run.
func New(opt Options) *Manager {
	if opt.AIMinutes == 0 {
		opt.AIMinutes = defaultAIMinutes
	}
	return &Manager{
		aiMinutes:  opt.AIMinutes,
		aiTick:     10 * time.Second,
		aiRetry:    aiRetry,
		advice:     make(map[string]*advice),
		opt:        opt,
		configPair: strategy.GetStringParam(opt.Config, "pair", ""),
		timeframe:  strategy.GetStringParam(opt.Config, "timeframe", "1h"),
		slots:      make(map[string]*slot),
	}
}

// Testnet reports whether the grids trade on OKX demo.
func (m *Manager) Testnet() bool { return m.opt.Testnet }

// Run starts the grids of the last session, plus the one in config.yaml, and
// keeps retrying those that fail to start, until quit is closed. The engine must
// be running.
func (m *Manager) Run(quit <-chan struct{}) error {
	if err := m.load(); err != nil {
		return err
	}
	if err := m.opt.Exchange.SubscribeOrders(m.onFill); err != nil {
		return fmt.Errorf("subscribe to fills: %w", err)
	}
	go m.watchDaily(quit)
	m.startPending()
	if m.opt.Analyst != nil {
		ctx, cancel := context.WithCancel(context.Background())
		go func() { <-quit; cancel() }()
		go m.advise(ctx)
	}
	go func() {
		t := time.NewTicker(retryInterval)
		defer t.Stop()
		for {
			select {
			case <-quit:
				return
			case <-t.C:
				m.startPending()
			}
		}
	}()
	return nil
}

func (m *Manager) load() error {
	account := "live"
	if m.opt.Testnet {
		account = "demo"
	}
	if err := m.daily.load(m.path("grid_daily.json"), account); err != nil {
		return err
	}
	var st savedState
	data, err := os.ReadFile(m.path("grids.json"))
	switch {
	case err == nil:
		if err := json.Unmarshal(data, &st); err != nil {
			return fmt.Errorf("parse %s: %w", m.path("grids.json"), err)
		}
	case !os.IsNotExist(err):
		return err
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	m.configOff = st.ConfigOff
	if st.AIMinutes != nil && checkAIMinutes(*st.AIMinutes) == nil {
		m.savedAI = st.AIMinutes
		m.aiMu.Lock()
		m.aiMinutes = *st.AIMinutes
		m.aiMu.Unlock()
	}
	for _, g := range st.Grids {
		if g.MaxLossPct == 0 { // saved by an older version
			g.MaxLossPct = m.configSettings().MaxLossPct
		}
		m.slots[g.Pair] = &slot{set: g.Settings, halted: g.Halted}
	}
	if p := m.configPair; p != "" && m.slots[p] == nil && m.configOff != p {
		s := &slot{set: m.configSettings(), fromConfig: true}
		if st.ConfigHalted {
			s.halted, s.byDaily, s.err = true, true, dailyHaltText
		}
		m.slots[p] = s
	}
	return nil
}

// save writes grids.json. Callers hold mu.
func (m *Manager) save() {
	st := savedState{Grids: []savedGrid{}, ConfigOff: m.configOff, AIMinutes: m.savedAI}
	for _, s := range m.slots {
		if !s.fromConfig {
			st.Grids = append(st.Grids, savedGrid{Settings: s.set, Halted: s.halted})
		} else if s.byDaily {
			st.ConfigHalted = true
		}
	}
	sort.Slice(st.Grids, func(i, j int) bool { return st.Grids[i].Pair < st.Grids[j].Pair })
	data, err := json.MarshalIndent(st, "", "  ")
	if err == nil {
		tmp := m.path("grids.json.tmp")
		if err = os.WriteFile(tmp, data, 0o600); err == nil {
			err = os.Rename(tmp, m.path("grids.json"))
		}
	}
	if err != nil {
		log.Error().Err(err).Msg("Saving grids.json failed, dashboard changes will be lost on restart")
	}
}

func (m *Manager) path(name string) string { return filepath.Join(m.opt.Dir, name) }

func (m *Manager) configSettings() Settings {
	c := m.opt.Config
	return Settings{
		Pair:       m.configPair,
		Direction:  strings.ToLower(strategy.GetStringParam(c, "direction", "auto")),
		MarginUSDT: strategy.GetFloatParam(c, "margin_usdt", 0),
		Leverage:   strategy.GetIntParam(c, "leverage", 3),
		SpacingPct: strategy.GetFloatParam(c, "spacing_pct", 1.5),
		Levels:     strategy.GetIntParam(c, "grid_levels", 15),
		MaxLossPct: strategy.GetFloatParam(c, "max_loss_pct", strategy.GetFloatParam(c, "max_drawdown_pct", 0.10)*100),
	}
}

// strategyConfig builds the parameters for a grid: those of config.yaml, with
// the pair-specific ones replaced.
func (m *Manager) strategyConfig(set Settings, fromConfig bool) map[string]interface{} {
	c := make(map[string]interface{}, len(m.opt.Config)+8)
	for k, v := range m.opt.Config {
		c[k] = v
	}
	if set.Pair != m.configPair {
		// These describe the pair in config.yaml. An AI signal for one coin must
		// not steer another, so other pairs look for a file of their own and
		// otherwise use the built-in trend detection.
		for _, k := range []string{"high_price", "low_price", "auto_range"} {
			delete(c, k)
		}
		c["ai_signal_path"] = m.path("ai_signal_" + set.Pair + ".json")
		c["state_path"] = m.path("grid_state_" + set.Pair + ".json")
	} else if _, ok := c["state_path"]; !ok {
		c["state_path"] = m.path("grid_state.json")
	}
	if m.opt.Analyst != nil {
		c["ai_signal_path"] = m.signalPath(set.Pair)
	}
	if !fromConfig {
		c["pair"] = set.Pair
		c["direction"] = set.Direction
		c["margin_usdt"] = set.MarginUSDT
		c["leverage"] = set.Leverage
		c["spacing_pct"] = set.SpacingPct
		c["grid_levels"] = set.Levels
		c["max_loss_pct"] = set.MaxLossPct
	}
	return c
}

// startPending starts every slot that should be running but is not.
func (m *Manager) startPending() {
	if !m.opt.Engine.IsRunning() || m.Daily().Locked {
		return
	}
	m.mu.Lock()
	var pending []*slot
	for _, s := range m.slots {
		if s.run == nil && !s.halted && !s.busy {
			s.busy = true
			pending = append(pending, s)
		}
	}
	m.mu.Unlock()
	for _, s := range pending {
		if err := m.launch(s, false); err != nil {
			log.Error().Err(err).Str("pair", s.set.Pair).Msg("Grid did not start, will retry")
		}
	}
}

// launch starts a slot the caller has marked busy. With resetLoss the loss limit
// counts from now, instead of going on from the last run.
func (m *Manager) launch(s *slot, resetLoss bool) error {
	r := newRunner(&grid.GridStrategy{})
	m.mu.Lock()
	s.run = r // fills may arrive as soon as Init places orders
	set, fromConfig := s.set, s.fromConfig
	m.mu.Unlock()

	m.daily.addPair(set.Pair)
	config := m.strategyConfig(set, fromConfig)
	config["reset_loss"] = resetLoss
	err := m.opt.Engine.AddStrategy(r.grid, config)
	if err == nil {
		err = m.subscribe(set.Pair, r)
		if err != nil {
			m.unsubscribe(set.Pair)
			m.opt.Engine.RemoveStrategy(r.grid)
		}
	}

	m.mu.Lock()
	defer m.mu.Unlock()
	s.busy = false
	if err != nil {
		s.run, s.err = nil, err.Error()
		close(r.quit)
		return err
	}
	s.err, s.halted = "", false
	go r.loop(func() { m.onHalt(s, r) })
	log.Info().Str("pair", set.Pair).Msg("Grid started")
	return nil
}

func (m *Manager) subscribe(pair string, r *runner) error {
	if err := m.opt.Exchange.SubscribeTicker(pair, r.tick); err != nil {
		return fmt.Errorf("subscribe ticker: %w", err)
	}
	if err := m.opt.Exchange.SubscribeCandles(pair, m.timeframe, r.candle); err != nil {
		return fmt.Errorf("subscribe candles: %w", err)
	}
	return nil
}

func (m *Manager) unsubscribe(pair string) {
	if u, ok := m.opt.Exchange.(interface{ Unsubscribe(pair, timeframe string) }); ok {
		u.Unsubscribe(pair, m.timeframe)
	}
}

// onHalt records that a grid ended itself, so that a restart does not put a
// grid back into a market that has just stopped it out. The config.yaml grid
// starts again with the process, as it always has.
func (m *Manager) onHalt(s *slot, r *runner) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if s.run == r && !s.halted {
		s.halted = true
		m.save()
	}
}

func (m *Manager) onFill(t exchange.Trade) {
	if m.opt.OnFill != nil {
		m.opt.OnFill(t)
	}
	m.countFill(t)
	m.mu.Lock()
	var r *runner
	if s := m.slots[t.Pair]; s != nil {
		r = s.run
	}
	m.mu.Unlock()
	if r != nil {
		r.fill(t)
	}
}

// Start opens a grid chosen on the dashboard. adopt allows taking over a
// position that already exists on the pair.
func (m *Manager) Start(set Settings, adopt bool) error {
	if err := set.validate(); err != nil {
		return err
	}
	if err := m.dailyError(); err != nil {
		return err
	}
	if !m.opt.Engine.IsRunning() {
		return errors.New("交易引擎已停止（可能触发了总回撤保护），请先重启程序")
	}

	m.mu.Lock()
	old := m.slots[set.Pair]
	if old != nil && (old.busy || (old.run != nil && !old.halted)) {
		m.mu.Unlock()
		return fmt.Errorf("%s 已经在运行", set.Pair)
	}
	known := old != nil || set.Pair == m.configPair
	s := &slot{set: set, busy: true}
	m.slots[set.Pair] = s
	m.mu.Unlock()

	// undo puts the previous slot back
	undo := func(err error) error {
		m.mu.Lock()
		defer m.mu.Unlock()
		if old != nil {
			m.slots[set.Pair] = old
		} else {
			delete(m.slots, set.Pair)
		}
		return err
	}

	if !known {
		if ok, err := m.isCandidate(set.Pair); err != nil {
			return undo(err)
		} else if !ok {
			return undo(fmt.Errorf("%s 不在可选列表里", set.Pair))
		}
	}
	if err := m.checkMargin(set, 0); err != nil {
		return undo(err)
	}
	if !adopt {
		positions, err := m.opt.Exchange.GetPositions(set.Pair)
		if err != nil {
			return undo(fmt.Errorf("查询持仓失败: %w", err))
		}
		if len(positions) > 0 {
			return undo(ErrPositionExists)
		}
	}
	if old != nil && old.run != nil {
		if _, closing := old.run.grid.Halted(); closing {
			return undo(fmt.Errorf("%s 正在平仓，请稍后再试", set.Pair))
		}
		m.retire(set.Pair, old.run)
		m.mu.Lock()
		old.run = nil
		m.mu.Unlock()
	}

	if err := m.launch(s, true); err != nil {
		if inner := errors.Unwrap(err); inner != nil {
			err = inner // without "init strategy grid"
		}
		return undo(err)
	}
	m.mu.Lock()
	if m.configOff == set.Pair {
		m.configOff = ""
	}
	m.save()
	m.mu.Unlock()
	m.dropViews()
	return nil
}

// checkMargin keeps all grids together within the account's means. held is what
// the pair's own grid already uses.
func (m *Manager) checkMargin(set Settings, held float64) error {
	balances, err := m.opt.Exchange.GetBalance("USDT")
	if err != nil {
		return fmt.Errorf("查询余额失败: %w", err)
	}
	var total, available float64
	for _, b := range balances {
		if b.Currency == "USDT" {
			total, available = b.Total, b.Available
		}
	}
	if extra := set.MarginUSDT - held; extra > available {
		return fmt.Errorf("还需要 %.2f USDT，可用余额只有 %.2f USDT", extra, available)
	}
	used := set.MarginUSDT
	var estimated []*runner
	m.mu.Lock()
	for pair, s := range m.slots {
		if pair == set.Pair || s.halted {
			continue
		}
		used += s.set.MarginUSDT
		if s.set.MarginUSDT == 0 && s.run != nil && !s.busy {
			estimated = append(estimated, s.run)
		}
	}
	m.mu.Unlock()
	for _, r := range estimated { // config.yaml grid without margin_usdt
		used += r.grid.Capital()
	}
	if limit := total * maxMarginShare; used > limit {
		return fmt.Errorf("所有网格合计投入 %.2f USDT，超过账户权益的 %.0f%%（%.2f USDT）", used, maxMarginShare*100, limit)
	}
	return nil
}

// Change is a new amount and loss limit for a running grid.
type Change struct {
	Pair       string  `json:"pair"`
	MarginUSDT float64 `json:"margin_usdt"`
	MaxLossPct float64 `json:"max_loss_pct"`
	Reduce     bool    `json:"reduce"`     // close the position's excess at market
	ResetLoss  bool    `json:"reset_loss"` // count the loss limit from now
	// Preview only reports the effect
	Preview bool `json:"preview"`
	// MaxExcess is the excess the user saw in the preview. If it has grown since,
	// the change is refused, so nobody closes more than they agreed to.
	MaxExcess float64 `json:"max_excess"`
}

// Update changes the amount of a running grid. The other settings need a stop
// and a new start, because they move the levels.
func (m *Manager) Update(c Change) (grid.ResizePlan, error) {
	var none grid.ResizePlan
	m.mu.Lock()
	s := m.slots[c.Pair]
	if s == nil || s.busy || s.halted || s.run == nil {
		m.mu.Unlock()
		return none, fmt.Errorf("%s 没有正在运行的网格，不能修改", c.Pair)
	}
	set, r := s.set, s.run
	s.busy = !c.Preview
	m.mu.Unlock()
	if !c.Preview {
		defer func() {
			m.mu.Lock()
			s.busy = false
			m.mu.Unlock()
			m.dropViews()
		}()
	}

	set.MarginUSDT, set.MaxLossPct = c.MarginUSDT, c.MaxLossPct
	if err := set.validate(); err != nil {
		return none, err
	}
	if held := r.grid.Capital(); set.MarginUSDT > held {
		if err := m.checkMargin(set, held); err != nil {
			return none, err
		}
	}
	plan, err := r.grid.PlanResize(set.MarginUSDT, set.MaxLossPct)
	if err != nil || c.Preview {
		return plan, err
	}
	if c.Reduce && plan.Excess > c.MaxExcess*1.05 {
		return plan, errors.New("仓位在预览之后变大了，请重新预览")
	}
	plan, err = r.grid.Resize(set.MarginUSDT, set.MaxLossPct, grid.ResizeOptions{Reduce: c.Reduce, ResetLoss: c.ResetLoss})
	if err != nil {
		return plan, err
	}
	m.mu.Lock()
	// From now on the pair is managed here, also if it came from config.yaml
	s.set, s.fromConfig = set, false
	m.save()
	m.mu.Unlock()
	return plan, nil
}

// Stop ends a grid and cancels its orders. With closePosition the position is
// closed too; otherwise it stays open, protected by the stop-loss on the
// exchange.
func (m *Manager) Stop(pair string, closePosition bool) error {
	m.mu.Lock()
	s := m.slots[pair]
	if s == nil {
		m.mu.Unlock()
		return fmt.Errorf("%s 没有网格", pair)
	}
	if s.busy {
		m.mu.Unlock()
		return fmt.Errorf("%s 正在启动或停止，请稍后再试", pair)
	}
	s.busy = true
	r := s.run
	m.mu.Unlock()

	if r != nil {
		var err error
		if closePosition {
			err = r.grid.EmergencyClose("页面手动停止")
		} else if _, closing := r.grid.Halted(); closing {
			err = errors.New("正在平仓，不能保留仓位")
		}
		if err != nil {
			m.mu.Lock()
			s.busy = false
			m.mu.Unlock()
			m.dropViews()
			return fmt.Errorf("%s 平仓未完成，程序会每 30 秒重试: %w", pair, err)
		}
		m.retire(pair, r)
	}

	m.mu.Lock()
	delete(m.slots, pair)
	if pair == m.configPair {
		m.configOff = pair
	}
	m.save()
	m.mu.Unlock()
	m.dropViews()
	return nil
}

func (m *Manager) retire(pair string, r *runner) {
	m.unsubscribe(pair)
	close(r.quit)
	m.opt.Engine.RemoveStrategy(r.grid)
}

// dropViews makes the next List fresh. List takes mu while holding viewMu, so
// callers must not hold mu.
func (m *Manager) dropViews() {
	m.viewMu.Lock()
	m.viewAt = time.Time{}
	m.viewMu.Unlock()
}

// List describes all grids, the config.yaml pair first. It is cached briefly:
// every open dashboard polls it, and each grid costs two requests.
func (m *Manager) List() []View {
	m.viewMu.Lock()
	defer m.viewMu.Unlock()
	if time.Since(m.viewAt) < viewTTL {
		return m.views
	}

	m.mu.Lock()
	views := make([]View, 0, len(m.slots))
	runs := make([]*runner, 0, len(m.slots))
	for _, s := range m.slots {
		v := View{Settings: s.set, FromConfig: s.fromConfig, Error: s.err, Status: "running"}
		r := s.run
		switch {
		case s.busy:
			v.Status, r = "busy", nil // Init holds the grid's lock
		case s.halted:
			v.Status = "halted"
		case r == nil:
			v.Status = "error"
		}
		views, runs = append(views, v), append(runs, r)
	}
	m.mu.Unlock()

	var wg sync.WaitGroup
	for i, r := range runs {
		if r == nil {
			continue
		}
		wg.Add(1)
		go func(v *View, g *grid.GridStrategy) {
			defer wg.Done()
			v.Stats = g.Stats()
			if halted, closing := g.Halted(); closing {
				v.Status = "closing"
			} else if halted {
				v.Status = "halted"
			} else if v.Stats["paused"] == true {
				v.Status = "paused"
			}
		}(&views[i], r.grid)
	}
	wg.Wait()

	sort.Slice(views, func(i, j int) bool {
		if a, b := views[i].Pair == m.configPair, views[j].Pair == m.configPair; a != b {
			return a
		}
		return views[i].Pair < views[j].Pair
	})
	m.views, m.viewAt = views, time.Now()
	return views
}

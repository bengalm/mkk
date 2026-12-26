package gridmgr

import (
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"sync"
	"time"

	"github.com/bengalm/mkk/pkg/exchange"
	"github.com/rs/zerolog/log"
)

// dailyCheck is how often grids that must end are looked for while the limit is hit.
var dailyCheck = 2 * time.Second

const dailyHaltText = "当日亏损达到上限，已停止"

// daily adds up what the grids realized today, after fees, in local time.
type daily struct {
	mu   sync.Mutex
	path string
	st   dailyState
	wake chan struct{}
}

type dailyState struct {
	Account string  `json:"account"` // live or demo
	Date    string  `json:"date"`
	PnL     float64 `json:"pnl"`
	// Tripped stays set for the day, even if closing the positions earned something
	Tripped bool `json:"tripped"`
	// Trades holds the orders counted so far: the exchange repeats recent fills
	// after every start.
	Trades map[string]bool `json:"trades"`
	// Pairs had a grid today. Fills can arrive after a grid was removed.
	Pairs map[string]bool `json:"pairs"`
}

// DailyView is the daily loss limit as shown on the dashboard.
type DailyView struct {
	PnL    float64 `json:"pnl"`
	Limit  float64 `json:"limit"` // 0 = off
	Locked bool    `json:"locked"`
}

func today() string { return time.Now().Format("2006-01-02") }

// roll starts a new day when the date has changed. Callers hold mu.
func (d *daily) roll() {
	if d.st.Date != today() {
		d.st = dailyState{Account: d.st.Account, Date: today()}
	}
	if d.st.Trades == nil {
		d.st.Trades = make(map[string]bool)
	}
	if d.st.Pairs == nil {
		d.st.Pairs = make(map[string]bool)
	}
}

func (d *daily) load(path, account string) error {
	d.mu.Lock()
	defer d.mu.Unlock()
	d.path, d.wake = path, make(chan struct{}, 1)
	data, err := os.ReadFile(path)
	switch {
	case err == nil:
		// Going on without it could lift today's stop
		if err := json.Unmarshal(data, &d.st); err != nil {
			return fmt.Errorf("parse %s: %w", path, err)
		}
	case !os.IsNotExist(err):
		return err
	}
	if d.st.Account != account {
		d.st = dailyState{Account: account}
	}
	d.roll()
	return nil
}

// save writes the state. Callers hold mu.
func (d *daily) save() {
	data, err := json.Marshal(d.st)
	if err == nil {
		tmp := d.path + ".tmp"
		if err = os.WriteFile(tmp, data, 0o600); err == nil {
			err = os.Rename(tmp, d.path)
		}
	}
	if err != nil {
		log.Error().Err(err).Msg("Saving the daily result failed, the daily loss limit may restart from an old value")
	}
}

func (d *daily) addPair(pair string) {
	d.mu.Lock()
	defer d.mu.Unlock()
	d.roll()
	if !d.st.Pairs[pair] {
		d.st.Pairs[pair] = true
		d.save()
	}
}

// add counts a fill and reports whether it made the day hit the limit.
func (d *daily) add(t exchange.Trade, limit float64) bool {
	d.mu.Lock()
	defer d.mu.Unlock()
	d.roll()
	if !d.st.Pairs[t.Pair] || d.st.Trades[t.ID] || t.Timestamp.Local().Format("2006-01-02") != d.st.Date {
		return false
	}
	d.st.Trades[t.ID] = true
	d.st.PnL += t.PnL + t.Fee // a fee paid is negative
	hit := limit > 0 && !d.st.Tripped && d.st.PnL <= -limit
	if hit {
		d.st.Tripped = true
	}
	d.save()
	return hit
}

// Daily returns today's realized result and the limit.
func (m *Manager) Daily() DailyView {
	m.daily.mu.Lock()
	defer m.daily.mu.Unlock()
	m.daily.roll()
	limit := max(0, m.opt.MaxDailyLoss)
	return DailyView{PnL: m.daily.st.PnL, Limit: limit, Locked: limit > 0 && m.daily.st.Tripped}
}

func (m *Manager) dailyError() error {
	if v := m.Daily(); v.Locked {
		return fmt.Errorf("今天网格的已实现亏损达到了每日上限 %.2f USDT，明天才能再启动网格", v.Limit)
	}
	return nil
}

// countFill adds a fill to the day. The grids are ended by watchDaily, because
// this runs on the exchange's connection, which must not wait for requests.
func (m *Manager) countFill(t exchange.Trade) {
	m.mu.Lock()
	managed := m.slots[t.Pair] != nil
	m.mu.Unlock()
	if managed {
		m.daily.addPair(t.Pair) // the grid may run since yesterday
	}
	if !m.daily.add(t, m.opt.MaxDailyLoss) {
		return
	}
	v := m.Daily()
	log.Error().Float64("pnl", v.PnL).Float64("limit", v.Limit).Msg("Daily loss limit reached, closing all grids")
	m.notify(fmt.Sprintf("🚨 今天网格已实现亏损 %.2f USDT，达到每日上限 %.2f USDT。正在停止全部网格并平仓，明天才能再启动。", -v.PnL, v.Limit))
	select {
	case m.daily.wake <- struct{}{}:
	default:
	}
}

func (m *Manager) notify(text string) {
	if m.opt.Notify != nil {
		go m.opt.Notify(text)
	}
}

func (m *Manager) watchDaily(quit <-chan struct{}) {
	t := time.NewTicker(dailyCheck)
	defer t.Stop()
	for {
		select {
		case <-quit:
			return
		case <-m.daily.wake:
		case <-t.C: // also catches a grid that was being started at that moment
		}
		if m.Daily().Locked {
			m.haltAll()
		}
	}
}

// haltAll closes every grid that has not ended. A close that fails is retried by
// the grid itself.
func (m *Manager) haltAll() {
	m.mu.Lock()
	var ending []*slot
	for _, s := range m.slots {
		if !s.halted && !s.busy {
			s.busy = true
			ending = append(ending, s)
		}
	}
	m.mu.Unlock()
	if len(ending) == 0 {
		return
	}
	var wg sync.WaitGroup
	for _, s := range ending {
		wg.Add(1)
		go func() {
			defer wg.Done()
			var err error
			if s.run != nil { // stable while busy
				err = s.run.grid.EmergencyClose("当日亏损达到上限")
			}
			m.mu.Lock()
			s.busy, s.halted, s.byDaily, s.err = false, true, true, dailyHaltText
			m.mu.Unlock()
			if err != nil {
				log.Error().Err(err).Str("pair", s.set.Pair).Msg("Closing at the daily loss limit failed, will retry")
			}
		}()
	}
	wg.Wait()
	m.mu.Lock()
	m.save()
	m.mu.Unlock()
	m.dropViews()
}

// SetDirection changes the direction of a running grid. closeOpposite allows
// closing a position that a fixed long or short grid could not work with.
func (m *Manager) SetDirection(pair, direction string, closeOpposite bool) error {
	switch direction {
	case "auto", "both", "long", "short":
	default:
		return fmt.Errorf("方向无效: %q", direction)
	}
	m.mu.Lock()
	s := m.slots[pair]
	if s == nil || s.busy || s.halted || s.run == nil {
		m.mu.Unlock()
		return fmt.Errorf("%s 没有正在运行的网格，不能修改", pair)
	}
	s.busy = true
	r := s.run
	m.mu.Unlock()

	err := r.grid.SetDirection(direction, closeOpposite)

	m.mu.Lock()
	s.busy = false
	if err == nil {
		// From now on the pair is managed here, also if it came from config.yaml
		s.set.Direction, s.fromConfig = direction, false
		m.save()
	}
	m.mu.Unlock()
	m.dropViews()
	return err
}

var errAIStopped = errors.New("AI 分析已关闭，这次的结果没有采用")

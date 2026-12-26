package grid

import (
	"encoding/json"
	"fmt"
	"math"
	"os"
	"strconv"
	"strings"
	"sync/atomic"
	"time"

	"github.com/bengalm/mkk/pkg/exchange"
	"github.com/rs/zerolog/log"
)

const (
	// maintenanceInterval paces position refresh, exchange stop sync, and
	// retries of failed cancels and closes.
	maintenanceInterval = 30 * time.Second

	// maxStateAge is how old a state file may be and still be resumed.
	maxStateAge = 7 * 24 * time.Hour

	// orderIDPrefix marks this strategy's orders, so leftovers from a crash can
	// be told apart from orders placed by hand.
	orderIDPrefix = "mkkg"
)

// stopLossPlacer is implemented by exchanges that can hold a stop-loss
// themselves, protecting the position while the bot is down.
type stopLossPlacer interface {
	// SetStopLoss replaces the bot's stop for the pair with one that closes the
	// whole position, which is long (Buy) or short (Sell).
	SetStopLoss(pair string, position exchange.OrderSide, trigger float64) error
	ClearStopLoss(pair string) error
}

type exchangeStop struct {
	side  exchange.OrderSide
	price float64
}

var orderSeq atomic.Uint64

func newClientID() string {
	return orderIDPrefix + strconv.FormatInt(time.Now().UnixMilli(), 36) + "x" + strconv.FormatUint(orderSeq.Add(1), 36)
}

// ── Stop levels ──

// refreshStops recomputes the stop levels from the current range. While a
// position is open its stop may only tighten: the grid follows the price, and a
// stop that followed along would never be reached in a slow trend.
func (g *GridStrategy) refreshStops() {
	if g.currentATR <= 0 {
		return
	}
	low := g.roundPrice(g.lowPrice - g.currentATR*1.5)
	high := g.roundPrice(g.highPrice + g.currentATR*1.5)
	if g.stopAnchor && g.netPos > 0 && g.stopLow > 0 {
		low = math.Max(low, g.stopLow)
	}
	if g.stopAnchor && g.netPos < 0 && g.stopHigh > 0 {
		high = math.Min(high, g.stopHigh)
	}
	g.stopLow, g.stopHigh = low, high
	g.updateStopLossPrice()
}

// updateStopLossPrice picks the level that matters now, for display and state.
func (g *GridStrategy) updateStopLossPrice() {
	g.stopLossPrice = g.stopLow
	if g.netPos < 0 || (g.netPos == 0 && g.effectiveDir == DirShort) {
		g.stopLossPrice = g.stopHigh
	}
}

// stopHit reports whether price is beyond the stop. The position decides which
// side counts; without one, a directional grid still stops on its losing side.
func (g *GridStrategy) stopHit(price float64) bool {
	long := g.netPos > 0 || (g.netPos == 0 && g.effectiveDir == DirLong)
	short := g.netPos < 0 || (g.netPos == 0 && g.effectiveDir == DirShort)
	return (long && g.stopLow > 0 && price <= g.stopLow) ||
		(short && g.stopHigh > 0 && price >= g.stopHigh)
}

// refreshPosition updates the net position (long positive) and average entry.
func (g *GridStrategy) refreshPosition() error {
	if !g.isSwap {
		return nil
	}
	positions, err := g.Exchange().GetPositions(g.pair)
	if err != nil {
		return fmt.Errorf("get positions: %w", err)
	}
	net, entry := 0.0, 0.0
	for _, p := range positions {
		if p.Pair != "" && p.Pair != g.pair {
			continue
		}
		if p.Side == exchange.Sell {
			net -= p.Size
		} else {
			net += p.Size
		}
		entry = p.EntryPrice
	}
	ended := g.netPos != 0 && net*g.netPos <= 0
	g.netPos, g.entryPrice = net, entry
	if ended {
		g.vanished = net == 0
		// Closed or flipped: the old anchor belonged to a position that is gone
		g.stopLow, g.stopHigh = 0, 0
		g.refreshStops()
	}
	g.updateStopLossPrice()
	return nil
}

// syncExchangeStop makes the stop held by the exchange match the position.
func (g *GridStrategy) syncExchangeStop() {
	sp, ok := g.Exchange().(stopLossPlacer)
	if !ok || !g.isSwap || !g.exchangeStop {
		return
	}
	if g.netPos == 0 {
		if g.exStop == nil || g.exStop.price != 0 {
			if err := sp.ClearStopLoss(g.pair); err != nil {
				log.Warn().Err(err).Msg("Clearing exchange stop-loss failed, will retry")
				return
			}
			g.exStop = &exchangeStop{}
		}
		return
	}
	want := exchangeStop{side: exchange.Buy, price: g.stopLow}
	if g.netPos < 0 {
		want = exchangeStop{side: exchange.Sell, price: g.stopHigh}
	}
	if want.price <= 0 || (g.exStop != nil && *g.exStop == want) {
		return
	}
	if err := sp.SetStopLoss(g.pair, want.side, want.price); err != nil {
		g.exStop = nil
		log.Error().Err(err).Float64("trigger", want.price).Msg("Exchange stop-loss NOT in place, will retry")
		if !g.exStopAlerted {
			g.exStopAlerted = true
			g.notify("stop_loss", GridNotification{
				Type:   "stop_loss",
				Pair:   g.pair,
				Reason: fmt.Sprintf("⚠️ 交易所止损单设置失败，仓位目前只有程序内止损，将自动重试: %v", err),
			})
		}
		return
	}
	g.exStop = &want
	g.exStopAlerted = false
	log.Info().Str("position", string(want.side)).Float64("trigger", want.price).Msg("Exchange stop-loss set")
}

// ── Maintenance ──

func (g *GridStrategy) maintenanceLoop() {
	ticker := time.NewTicker(maintenanceInterval)
	defer ticker.Stop()
	for {
		select {
		case <-g.aiPollStop:
			return
		case <-ticker.C:
			g.opMu.Lock()
			if g.IsActive() {
				g.maintain()
			}
			g.opMu.Unlock()
		}
	}
}

func (g *GridStrategy) maintain() {
	hadOrphans := len(g.orphans) > 0
	g.sweepOrphans()
	if g.stopped && hadOrphans && !g.closePending {
		// An order that outlived the emergency close may have filled since
		if err := g.refreshPosition(); err != nil || g.netPos != 0 {
			g.closePending = true
		}
	}
	if g.closePending {
		if err := g.flatten(); err == nil {
			g.notify("emergency", GridNotification{Type: "emergency", Pair: g.pair, Reason: "🚨 重试成功，仓位已全部平掉"})
		}
		return
	}
	if g.stopped {
		return
	}
	if err := g.refreshPosition(); err != nil {
		log.Warn().Err(err).Msg("Position refresh failed")
		return
	}
	if g.haltIfStopFired() {
		return
	}
	g.syncExchangeStop()
}

// haltIfStopFired ends the grid when the exchange stop closed its position.
func (g *GridStrategy) haltIfStopFired() bool {
	if !g.vanished {
		return false
	}
	g.vanished = false
	if !g.exchangeStopFired() {
		return false
	}
	log.Warn().Msg("Position was closed by the exchange stop-loss, halting grid")
	_ = g.emergencyClose("exchange_stop_loss")
	return true
}

// exchangeStopFired reports, for a position that just disappeared, whether the
// price is beyond the stop the exchange was holding.
func (g *GridStrategy) exchangeStopFired() bool {
	if g.exStop == nil || g.exStop.price <= 0 {
		return false
	}
	tk, err := g.Exchange().GetTicker(g.pair)
	if err != nil {
		return false
	}
	if g.exStop.side == exchange.Sell {
		return tk.Last >= g.exStop.price
	}
	return tk.Last <= g.exStop.price
}

// sweepOrphans retries orders whose cancel failed, until the exchange no longer
// lists them.
func (g *GridStrategy) sweepOrphans() {
	if len(g.orphans) == 0 {
		return
	}
	live, err := g.Exchange().GetOpenOrders(g.pair)
	if err != nil {
		log.Warn().Err(err).Int("orders", len(g.orphans)).Msg("Cannot check uncancelled orders, will retry")
		return
	}
	still := make(map[string]bool)
	for _, o := range live {
		if g.orphans[o.ID] && g.Exchange().CancelOrder(g.pair, o.ID) != nil {
			still[o.ID] = true
		}
	}
	g.orphans = still
	if len(still) > 0 {
		log.Error().Int("orders", len(still)).Msg("Orders still live after a failed cancel, will retry")
	}
}

// cancelLeftovers cancels this strategy's orders from an earlier run that did
// not shut down cleanly. Without it a restart would stack a second grid.
func (g *GridStrategy) cancelLeftovers() error {
	live, err := g.Exchange().GetOpenOrders(g.pair)
	if err != nil {
		return fmt.Errorf("list open orders: %w", err)
	}
	for _, o := range live {
		if strings.HasPrefix(o.ClientID, orderIDPrefix) {
			if err := g.Exchange().CancelOrder(g.pair, o.ID); err != nil {
				log.Warn().Err(err).Str("id", o.ID).Msg("Cancel of leftover order failed, will retry")
				g.orphans[o.ID] = true
			}
		}
	}
	return nil
}

// ── Emergency close ──

// EmergencyClose cancels all orders, closes the position and halts the grid.
// An error means the position may still be open; closing is then retried in the
// background, and calling again retries immediately.
func (g *GridStrategy) EmergencyClose(reason string) error {
	g.opMu.Lock()
	defer g.opMu.Unlock()
	if g.stopped {
		if g.closePending {
			return g.flatten()
		}
		return nil
	}
	return g.emergencyClose(reason)
}

// flatten closes the position and, only once that worked, the exchange stop.
func (g *GridStrategy) flatten() error {
	if !g.isSwap {
		g.closePending = false
		return nil
	}
	g.closePending = true
	var err error
	for attempt := 1; attempt <= 3; attempt++ {
		if err = g.closeAllPositions(); err == nil {
			break
		}
		log.Error().Err(err).Int("attempt", attempt).Msg("Emergency close failed")
		time.Sleep(time.Duration(attempt) * emergencyRetryDelay)
	}
	if err != nil {
		return err
	}
	g.closePending = false
	g.netPos = 0
	g.syncExchangeStop()
	return nil
}

// ── Close orders after a rebuild ──

// closeOrders returns reduce-only orders covering the open position of a
// directional grid. A rebuild cancels the previous ones, which would leave the
// position without any take-profit. They are never placed below break-even:
// limiting losses is the stop's job.
func (g *GridStrategy) closeOrders(last float64) []exchange.OrderRequest {
	var side exchange.OrderSide
	var levels []float64
	step := 1 + g.spacingPct/100

	switch {
	case g.effectiveDir == DirLong && g.netPos > 0:
		side = exchange.Sell
		floor := math.Max(last, g.entryPrice)
		for _, p := range g.gridPrices {
			if p > floor {
				levels = append(levels, p)
			}
		}
		if len(levels) == 0 {
			levels = []float64{g.roundPrice(floor * step)}
		}
	case g.effectiveDir == DirShort && g.netPos < 0:
		side = exchange.Buy
		ceil := last
		if g.entryPrice > 0 {
			ceil = math.Min(last, g.entryPrice)
		}
		for i := len(g.gridPrices) - 1; i >= 0; i-- {
			if p := g.gridPrices[i]; p < ceil {
				levels = append(levels, p)
			}
		}
		if len(levels) == 0 {
			levels = []float64{g.roundPrice(ceil / step)}
		}
	default:
		return nil
	}

	// One grid quantity per level, nearest first; the last takes the rest.
	var reqs []exchange.OrderRequest
	remaining := math.Abs(g.netPos)
	for i, price := range levels {
		amount := math.Min(g.quantityPerGrid, remaining)
		if i == len(levels)-1 {
			amount = remaining
		}
		amount = math.Round(amount*1e8) / 1e8
		if amount <= 0 {
			break
		}
		reqs = append(reqs, exchange.OrderRequest{
			Pair: g.pair, Side: side, Type: exchange.OrderLimit, Price: price,
			Amount: amount, ReduceOnly: true, ClientID: newClientID(),
		})
		remaining -= amount
	}
	return reqs
}

// ── State ──

type gridState struct {
	SavedAt       time.Time         `json:"saved_at"`
	Halted        bool              `json:"halted"` // ended by an emergency close
	Pair          string            `json:"pair"`
	HighPrice     float64           `json:"high_price"`
	LowPrice      float64           `json:"low_price"`
	SpacingPct    float64           `json:"spacing_pct"`
	EffectiveDir  string            `json:"effective_dir"`
	Orders        map[string]string `json:"orders"`
	Profit        float64           `json:"profit"`
	TotalTrades   int               `json:"total_trades"`
	NetPosition   float64           `json:"net_position"`
	StopLossPrice float64           `json:"stop_loss_price"`
	StopLow       float64           `json:"stop_low"`
	StopHigh      float64           `json:"stop_high"`
	CurrentATR    float64           `json:"current_atr"`
	StartEquity   float64           `json:"start_equity"`
	StartTime     time.Time         `json:"start_time"`
	RebuildCount  int               `json:"rebuild_count"`
	Ledger        *ledger           `json:"ledger,omitempty"`
}

// ledger holds the reference points of the loss limit. Files of older versions
// lack it; the limit then counts from the start.
type ledger struct {
	Adopted  float64 `json:"adopted"`
	LossBase float64 `json:"loss_base"`
}

// SaveState persists current grid state to a JSON file for crash recovery.
func (g *GridStrategy) SaveState() error {
	g.opMu.Lock()
	defer g.opMu.Unlock()
	return g.saveState()
}

func (g *GridStrategy) saveState() error {
	if g.statePath == "" || !g.stateReady {
		return nil
	}
	g.gridMu.RLock()
	orders := make(map[string]string, len(g.orders))
	for k, v := range g.orders {
		orders[g.px(k)] = v
	}
	g.gridMu.RUnlock()

	data, err := json.MarshalIndent(gridState{
		SavedAt: time.Now().UTC(), Halted: g.stopped,
		Pair: g.pair, HighPrice: g.highPrice, LowPrice: g.lowPrice, SpacingPct: g.spacingPct,
		EffectiveDir: string(g.effectiveDir), Orders: orders,
		Profit: g.profit, TotalTrades: g.totalTrades, NetPosition: g.netPos,
		StopLossPrice: g.stopLossPrice, StopLow: g.stopLow, StopHigh: g.stopHigh,
		CurrentATR: g.currentATR, StartEquity: g.startEquity, StartTime: g.startTime,
		RebuildCount: g.rebuildCount, Ledger: &ledger{Adopted: g.adopted, LossBase: g.lossBase},
	}, "", "  ")
	if err != nil {
		return err
	}
	// Rename so a crash while writing cannot leave a truncated file
	tmp := g.statePath + ".tmp"
	if err := os.WriteFile(tmp, data, 0600); err != nil {
		return err
	}
	return os.Rename(tmp, g.statePath)
}

// restoreState resumes the statistics, the reference points of the loss limit,
// and the stop levels of a position that is still open. Orders are not
// restored: the grid is rebuilt around the current price. The run-time limit
// counts from this start, or a restart after a long run would close at once.
func (g *GridStrategy) restoreState() {
	if g.statePath == "" {
		return
	}
	data, err := os.ReadFile(g.statePath)
	if err != nil {
		if !os.IsNotExist(err) {
			log.Warn().Err(err).Msg("Grid state unreadable, starting fresh")
		}
		return
	}
	var st gridState
	if err := json.Unmarshal(data, &st); err != nil {
		log.Warn().Err(err).Msg("Grid state corrupt, starting fresh")
		return
	}
	// Files from versions without saved_at also count as too old
	if st.Pair != g.pair || st.Halted || time.Since(st.SavedAt) > maxStateAge {
		log.Info().Str("pair", st.Pair).Bool("halted", st.Halted).Time("saved_at", st.SavedAt).Msg("Previous grid state not resumed")
		return
	}
	g.profit = st.Profit
	g.totalTrades = st.TotalTrades
	g.rebuildCount = st.RebuildCount
	g.ledgerSince = st.SavedAt
	if st.Ledger != nil {
		g.adopted, g.lossBase, g.ledgerResumed = st.Ledger.Adopted, st.Ledger.LossBase, true
	}
	if st.StartEquity > 0 {
		g.startEquity = st.StartEquity
	}
	if g.netPos*st.NetPosition > 0 {
		g.stopLow, g.stopHigh = st.StopLow, st.StopHigh
	}
	log.Info().Float64("profit", g.profit).Int("trades", g.totalTrades).Float64("start_equity", g.startEquity).
		Float64("net_position", g.netPos).Msg("Grid state resumed")
}

package trader

import (
	"fmt"
	"math"
	"sync"
	"time"

	"github.com/bengalm/mkk/pkg/eventbus"
	"github.com/bengalm/mkk/pkg/exchange"
	"github.com/bengalm/mkk/pkg/exchange/okx"
	"github.com/bengalm/mkk/pkg/repository"
	"github.com/bengalm/mkk/pkg/strategy"
	"github.com/rs/zerolog/log"
)

// RiskConfig holds risk management parameters.
type RiskConfig struct {
	MaxPositionSize  float64 `yaml:"max_position_size"`
	MaxDailyLoss     float64 `yaml:"max_daily_loss"`
	MaxDrawdownPct   float64 `yaml:"max_drawdown_pct"`
	MaxOpenPositions int     `yaml:"max_open_positions"`
	DefaultLeverage  int     `yaml:"default_leverage"`
	MinRiskReward    float64 `yaml:"min_risk_reward"`
}

// DefaultRiskConfig returns sensible defaults.
func DefaultRiskConfig() RiskConfig {
	return RiskConfig{
		MaxPositionSize:  100,
		MaxDailyLoss:     30,
		MaxDrawdownPct:   15,
		MaxOpenPositions: 3,
		DefaultLeverage:  5,
		MinRiskReward:    2.0,
	}
}

// Notifier is the interface for sending notifications.
type Notifier interface {
	NotifyTrade(pair, side string, price, amount float64) error
	NotifyPnL(pair string, pnl float64) error
	NotifyError(context string, errMsg string) error
	NotifyRiskAlert(message string) error
}

// Engine is the live trading engine.
type Engine struct {
	exchange  exchange.Exchange
	bus       *eventbus.EventBus
	manager   *strategy.Manager
	risk      RiskConfig
	repo      *repository.Repository
	notifier  Notifier
	positions map[string]*ManagedPosition
	mu        sync.RWMutex
	running   bool
	quit      chan struct{}
	started   chan struct{} // closed by Start
	stopOnce  sync.Once

	// Daily P&L tracking
	dailyPnL      float64
	dailyReset    time.Time
	peakEquity    float64
	initialEquity float64
}

// ManagedPosition tracks a position managed by the engine.
type ManagedPosition struct {
	Strategy   string             `json:"strategy"`
	Pair       string             `json:"pair"`
	Side       exchange.OrderSide `json:"side"`
	EntryPrice float64            `json:"entry_price"`
	Amount     float64            `json:"amount"`
	StopLoss   float64            `json:"stop_loss"`
	TakeProfit float64            `json:"take_profit"`
	OpenTime   time.Time          `json:"open_time"`
	OrderID    string             `json:"order_id"`
}

// NewEngine creates a new trading engine.
func NewEngine(ex exchange.Exchange, bus *eventbus.EventBus, risk RiskConfig, repo *repository.Repository, n Notifier) *Engine {
	if n == nil {
		n = noopNotifier{}
	}
	return &Engine{
		exchange:      ex,
		bus:           bus,
		manager:       strategy.NewManager(),
		risk:          risk,
		repo:          repo,
		notifier:      n,
		positions:     make(map[string]*ManagedPosition),
		quit:          make(chan struct{}),
		started:       make(chan struct{}),
		dailyReset:    time.Now().Truncate(24 * time.Hour),
		initialEquity: 0,
		peakEquity:    0,
	}
}

// noopNotifier is used when no notifier is configured.
type noopNotifier struct{}

func (noopNotifier) NotifyTrade(string, string, float64, float64) error { return nil }
func (noopNotifier) NotifyPnL(string, float64) error                    { return nil }
func (noopNotifier) NotifyError(string, string) error                   { return nil }
func (noopNotifier) NotifyRiskAlert(string) error                       { return nil }

// AddStrategy adds a strategy to the engine.
func (e *Engine) AddStrategy(s strategy.Strategy, config map[string]interface{}) error {
	if err := s.Init(config, e.exchange, e.bus); err != nil {
		s.Stop() // it may already have placed orders or started loops
		return fmt.Errorf("init strategy %s: %w", s.Name(), err)
	}
	e.manager.Add(s)

	select {
	case <-e.quit:
		// The engine shut down meanwhile, so nothing would watch this strategy
		e.RemoveStrategy(s)
		return fmt.Errorf("trading engine is stopped")
	default:
	}

	go e.consumeSignals(s)

	log.Info().Str("strategy", s.Name()).Msg("Strategy added to trading engine")
	return nil
}

// RemoveStrategy stops a strategy and takes it out of the engine.
func (e *Engine) RemoveStrategy(s strategy.Strategy) {
	s.Stop()
	e.manager.Remove(s)
}

// IsRunning reports whether the engine is started and not stopped.
func (e *Engine) IsRunning() bool { return e.isRunning() }

// Start starts the trading engine.
func (e *Engine) Start() error {
	// Restore positions from repository
	if e.repo != nil {
		positions, err := e.repo.GetOpenPositions()
		if err != nil {
			log.Warn().Err(err).Msg("Failed to restore positions from repository")
		} else {
			for _, p := range positions {
				pair, _ := p["pair"].(string)
				side, _ := p["side"].(string)
				strategy, _ := p["strategy"].(string)
				entryPrice, _ := p["entry_price"].(float64)
				amount, _ := p["amount"].(float64)
				stopLoss, _ := p["stop_loss"].(float64)
				takeProfit, _ := p["take_profit"].(float64)
				orderID, _ := p["order_id"].(string)
				mp := &ManagedPosition{
					Strategy:   strategy,
					Pair:       pair,
					Side:       exchange.OrderSide(side),
					EntryPrice: entryPrice,
					Amount:     amount,
					StopLoss:   stopLoss,
					TakeProfit: takeProfit,
					OrderID:    orderID,
				}
				e.mu.Lock()
				e.positions[pair] = mp
				e.mu.Unlock()
			}
			if len(e.positions) > 0 {
				log.Info().Int("count", len(e.positions)).Msg("Restored positions from repository")
			}
		}
	}

	// Get initial balance
	balances, err := e.exchange.GetBalance("USDT")
	if err != nil {
		return fmt.Errorf("get balance: %w", err)
	}
	equity, _ := usdtEquity(balances)

	e.mu.Lock()
	e.initialEquity = equity
	e.peakEquity = equity
	e.running = true
	e.mu.Unlock()
	close(e.started)
	log.Info().
		Float64("equity", equity).
		Msg("Trading engine started")

	go e.run()

	return nil
}

// Stop gracefully shuts down the engine. It is safe to call more than once:
// the drawdown check and process shutdown may both do so.
func (e *Engine) Stop() {
	e.stopOnce.Do(func() {
		e.mu.Lock()
		e.running = false
		e.mu.Unlock()
		close(e.quit)
		e.manager.StopAll()
		log.Info().Msg("Trading engine stopped")
	})
}

func (e *Engine) isRunning() bool {
	e.mu.RLock()
	defer e.mu.RUnlock()
	return e.running
}

// usdtEquity finds the USDT total; ok is false when USDT is not listed.
func usdtEquity(balances []exchange.Balance) (total float64, ok bool) {
	for _, b := range balances {
		if b.Currency == "USDT" {
			return b.Total, true
		}
	}
	return 0, false
}

// run is the main event loop.
func (e *Engine) run() {
	ticker := time.NewTicker(30 * time.Second)
	defer ticker.Stop()

	for {
		select {
		case <-ticker.C:
			e.checkRiskLimits()
			e.resetDailyPnL()
		case <-e.quit:
			return
		}
	}
}

// signalProvider is an interface for strategies that expose a signal channel.
type signalProvider interface {
	Signals() <-chan strategy.TradeSignal
}

// consumeSignals processes strategy signals.
func (e *Engine) consumeSignals(s strategy.Strategy) {
	sp, ok := s.(signalProvider)
	if !ok {
		return
	}

	// Strategies may emit during Init, before the engine starts. Those signals
	// wait in the channel until then.
	select {
	case <-e.started:
	case <-e.quit:
		return
	}

	for sig := range sp.Signals() {
		if !e.isRunning() {
			return
		}
		e.processSignal(sig)
	}
}

// processSignal handles a single trade signal.
func (e *Engine) processSignal(sig strategy.TradeSignal) {
	log.Info().
		Str("action", string(sig.Action)).
		Str("pair", sig.Pair).
		Float64("price", sig.Price).
		Float64("amount", sig.Amount).
		Str("strategy", sig.Strategy).
		Msg("Processing signal")

	if !e.checkPreTrade(sig) {
		log.Warn().Str("pair", sig.Pair).Msg("Signal rejected by risk check")
		e.notifier.NotifyRiskAlert(fmt.Sprintf("Signal rejected for %s: risk check failed (%s)", sig.Pair, sig.Strategy))
		return
	}

	switch sig.Action {
	case strategy.ActionBuy, strategy.ActionSell:
		e.openPosition(sig)
	case strategy.ActionCloseLong, strategy.ActionCloseShort:
		e.closePositionFromSignal(sig)
	default:
		log.Debug().Str("action", string(sig.Action)).Msg("Ignoring signal action")
	}
}

// checkPreTrade validates a signal against risk rules.
func (e *Engine) checkPreTrade(sig strategy.TradeSignal) bool {
	// Limits restrict new exposure. A close must always go through, above all
	// once a loss limit has been hit.
	if sig.Action == strategy.ActionCloseLong || sig.Action == strategy.ActionCloseShort {
		return true
	}

	e.mu.RLock()
	openCount := len(e.positions)
	pos, adding := e.positions[sig.Pair]
	held := 0.0
	if adding {
		held = pos.Amount * pos.EntryPrice
	}
	dailyPnL := e.dailyPnL
	e.mu.RUnlock()

	if dailyPnL <= -e.risk.MaxDailyLoss {
		log.Warn().
			Float64("daily_loss", dailyPnL).
			Float64("max_loss", e.risk.MaxDailyLoss).
			Msg("Daily loss limit reached")
		return false
	}

	if sig.Action == strategy.ActionBuy || sig.Action == strategy.ActionSell {
		if adding && pos.Side != entrySide(sig.Action) {
			log.Warn().Str("pair", sig.Pair).Msg("Opposite position already open")
			return false
		}
		if !adding && openCount >= e.risk.MaxOpenPositions {
			log.Warn().
				Int("open", openCount).
				Int("max", e.risk.MaxOpenPositions).
				Msg("Max open positions reached")
			return false
		}
	}

	cost := held + sig.Amount*sig.Price
	if cost > e.risk.MaxPositionSize {
		log.Warn().
			Float64("cost", cost).
			Float64("max", e.risk.MaxPositionSize).
			Msg("Position size exceeds limit")
		return false
	}

	if sig.StopLoss > 0 && sig.TakeProfit > 0 {
		risk := math.Abs(sig.Price - sig.StopLoss)
		reward := math.Abs(sig.TakeProfit - sig.Price)
		if risk > 0 {
			rr := reward / risk
			if rr < e.risk.MinRiskReward {
				log.Warn().
					Float64("rr", rr).
					Float64("min_rr", e.risk.MinRiskReward).
					Msg("Risk/reward ratio too low")
				return false
			}
		}
	}

	return true
}

func entrySide(a strategy.SignalAction) exchange.OrderSide {
	if a == strategy.ActionSell {
		return exchange.Sell
	}
	return exchange.Buy
}

// openPosition places a real order, adding to an existing position if any.
func (e *Engine) openPosition(sig strategy.TradeSignal) {
	side := entrySide(sig.Action)

	if okxEx, ok := e.exchange.(*okx.OKXExchange); ok {
		if err := okxEx.SetLeverage(sig.Pair, e.risk.DefaultLeverage, "isolated"); err != nil {
			log.Warn().Err(err).Str("pair", sig.Pair).Msg("Failed to set leverage (may already be set)")
		}
	}

	orderReq := exchange.OrderRequest{
		Pair:   sig.Pair,
		Side:   side,
		Type:   sig.Type,
		Amount: sig.Amount,
	}

	if sig.Type == exchange.OrderLimit {
		orderReq.Price = sig.Price
	}

	order, err := e.exchange.PlaceOrder(orderReq)
	if err != nil {
		log.Error().Err(err).Str("pair", sig.Pair).Msg("Failed to place order")
		if e.bus != nil {
			e.bus.Publish(eventbus.TopicError, map[string]interface{}{
				"error":  err.Error(),
				"signal": sig,
			})
		}
		e.notifier.NotifyError("place_order", fmt.Sprintf("Failed to place order for %s: %v", sig.Pair, err))
		return
	}

	pos := &ManagedPosition{
		Strategy:   sig.Strategy,
		Pair:       sig.Pair,
		Side:       side,
		EntryPrice: sig.Price,
		Amount:     sig.Amount,
		StopLoss:   sig.StopLoss,
		TakeProfit: sig.TakeProfit,
		OpenTime:   time.Now(),
		OrderID:    order.ID,
	}

	e.mu.Lock()
	if prev, ok := e.positions[sig.Pair]; ok && prev.Side == side {
		pos.Amount += prev.Amount
		pos.EntryPrice = (prev.EntryPrice*prev.Amount + sig.Price*sig.Amount) / pos.Amount
		pos.OpenTime = prev.OpenTime
	}
	e.positions[sig.Pair] = pos
	e.mu.Unlock()

	if e.repo != nil {
		if err := e.repo.SavePosition(&exchange.Position{
			Pair: pos.Pair, Side: pos.Side, Size: pos.Amount, EntryPrice: pos.EntryPrice, Timestamp: pos.OpenTime,
		}, pos.Strategy, pos.OrderID, pos.StopLoss, pos.TakeProfit); err != nil {
			log.Error().Err(err).Str("pair", pos.Pair).Msg("Failed to save position")
		}
	}

	log.Info().
		Str("pair", sig.Pair).
		Str("side", string(side)).
		Str("order_id", order.ID).
		Float64("price", sig.Price).
		Msg("Position opened")

	if e.bus != nil {
		e.bus.Publish(eventbus.TopicPosition, pos)
	}

	// Send notification
	e.notifier.NotifyTrade(sig.Pair, string(side), sig.Price, sig.Amount)
}

// closePositionFromSignal closes a position based on signal.
func (e *Engine) closePositionFromSignal(sig strategy.TradeSignal) {
	e.mu.RLock()
	_, exists := e.positions[sig.Pair]
	e.mu.RUnlock()
	if !exists {
		log.Warn().Str("pair", sig.Pair).Msg("No position to close")
		return
	}
	_ = e.closePosition(sig.Pair, sig.Price) // reported inside
}

// closePosition market-closes a tracked position; price is used for the PnL.
func (e *Engine) closePosition(pair string, price float64) error {
	e.mu.RLock()
	pos, exists := e.positions[pair]
	e.mu.RUnlock()
	if !exists {
		return nil
	}

	closeSide := exchange.Sell
	if pos.Side == exchange.Sell {
		closeSide = exchange.Buy
	}

	_, err := e.exchange.PlaceOrder(exchange.OrderRequest{
		Pair:       pair,
		Side:       closeSide,
		Type:       exchange.OrderMarket,
		Amount:     pos.Amount,
		ReduceOnly: true,
	})
	if err != nil {
		log.Error().Err(err).Str("pair", pair).Msg("Failed to close position")
		e.notifier.NotifyError("close_position", fmt.Sprintf("Failed to close %s: %v", pair, err))
		return err
	}

	pnl := (price - pos.EntryPrice) * pos.Amount
	if pos.Side == exchange.Sell {
		pnl = -pnl
	}

	// Only forget the position once the close order is accepted, so a failed
	// close can be retried.
	e.mu.Lock()
	delete(e.positions, pair)
	e.dailyPnL += pnl
	dailyPnL := e.dailyPnL
	e.mu.Unlock()

	// Delete position from repository
	if e.repo != nil {
		if err := e.repo.DeletePosition(pair); err != nil {
			log.Error().Err(err).Str("pair", pair).Msg("Failed to delete position from repository")
		}
	}

	log.Info().
		Str("pair", pair).
		Float64("pnl", pnl).
		Float64("daily_pnl", dailyPnL).
		Msg("Position closed")

	if e.bus != nil {
		e.bus.Publish(eventbus.TopicTrade, map[string]interface{}{
			"pair":  pair,
			"pnl":   pnl,
			"price": price,
		})
	}

	// Send notification
	e.notifier.NotifyPnL(pair, pnl)
	return nil
}

// emergencyCloser is implemented by strategies that trade on the exchange
// directly, so the engine does not know their positions.
type emergencyCloser interface {
	EmergencyClose(reason string) error
}

// closeEverything closes all positions and returns the first failure.
func (e *Engine) closeEverything(reason string) error {
	var firstErr error
	fail := func(err error) {
		if err != nil && firstErr == nil {
			firstErr = err
		}
	}
	for _, s := range e.manager.List() {
		if c, ok := s.(emergencyCloser); ok {
			fail(c.EmergencyClose(reason))
		}
	}
	for pair, pos := range e.GetPositions() {
		price := pos.EntryPrice
		if tk, err := e.exchange.GetTicker(pair); err == nil {
			price = tk.Last
		}
		fail(e.closePosition(pair, price))
	}
	return firstErr
}

// checkRiskLimits monitors drawdown.
func (e *Engine) checkRiskLimits() {
	balances, err := e.exchange.GetBalance("USDT")
	if err != nil {
		return
	}

	equity, ok := usdtEquity(balances)
	if !ok {
		// Missing data is not a 100% drawdown
		log.Warn().Msg("USDT balance missing from response, skipping drawdown check")
		return
	}

	e.mu.Lock()
	if equity > e.peakEquity {
		e.peakEquity = equity
	}
	drawdown := 0.0
	if e.peakEquity > 0 {
		drawdown = (e.peakEquity - equity) / e.peakEquity * 100
	}
	e.mu.Unlock()

	if drawdown > e.risk.MaxDrawdownPct {
		log.Error().
			Float64("drawdown", drawdown).
			Float64("max", e.risk.MaxDrawdownPct).
			Msg("Max drawdown exceeded! Closing positions and stopping engine")

		e.notifier.NotifyRiskAlert(fmt.Sprintf("Max drawdown exceeded: %.2f%% (limit: %.2f%%)", drawdown, e.risk.MaxDrawdownPct))
		if err := e.closeEverything("engine_max_drawdown"); err != nil {
			// Stay alive: the next check tries again
			log.Error().Err(err).Msg("Positions not fully closed, engine keeps running to retry")
			e.notifier.NotifyError("max_drawdown", fmt.Sprintf("Positions not fully closed, retrying: %v", err))
			return
		}
		e.Stop()
	}
}

// resetDailyPnL resets daily PnL at midnight.
func (e *Engine) resetDailyPnL() {
	e.mu.Lock()
	defer e.mu.Unlock()
	now := time.Now().Truncate(24 * time.Hour)
	if now.After(e.dailyReset) {
		log.Info().Float64("yesterday_pnl", e.dailyPnL).Msg("Daily PnL reset")
		e.dailyPnL = 0
		e.dailyReset = now
	}
}

// GetPositions returns current positions.
func (e *Engine) GetPositions() map[string]*ManagedPosition {
	e.mu.RLock()
	defer e.mu.RUnlock()

	result := make(map[string]*ManagedPosition, len(e.positions))
	for k, v := range e.positions {
		copy := *v
		result[k] = &copy
	}
	return result
}

// GetStats returns engine statistics.
func (e *Engine) GetStats() map[string]interface{} {
	e.mu.RLock()
	defer e.mu.RUnlock()

	return map[string]interface{}{
		"running":        e.running,
		"open_positions": len(e.positions),
		"daily_pnl":      math.Round(e.dailyPnL*100) / 100,
		"peak_equity":    e.peakEquity,
		"initial_equity": e.initialEquity,
		"strategies":     e.manager.List(),
	}
}

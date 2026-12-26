package grid

import (
	"encoding/json"
	"fmt"
	"math"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"sync"
	"time"

	"github.com/bengalm/mkk/pkg/eventbus"
	"github.com/bengalm/mkk/pkg/exchange"
	"github.com/bengalm/mkk/pkg/exchange/okx"
	"github.com/bengalm/mkk/pkg/strategy"
	"github.com/rs/zerolog/log"
)

func init() {
	strategy.Register("grid", func() strategy.Strategy { return &GridStrategy{} })
}

type Direction string

const (
	DirAuto  Direction = "auto"
	DirBoth  Direction = "both"
	DirLong  Direction = "long"
	DirShort Direction = "short"
)

type Trend string

const (
	TrendUp   Trend = "up"
	TrendDown Trend = "down"
	TrendSide Trend = "sideways"
)

// AISignal is the AI trend signal file format.
type AISignal struct {
	Direction   string  `json:"direction"`    // "long", "short", "neutral"
	Confidence  float64 `json:"confidence"`   // 0.0 - 1.0
	Reason      string  `json:"reason"`       // human-readable analysis
	Timestamp   string  `json:"timestamp"`    // ISO 8601
	PriceTarget float64 `json:"price_target"` // optional price target
	StopHint    float64 `json:"stop_hint"`    // optional stop-loss hint
	Expires     string  `json:"expires,omitempty"` // ISO 8601; by default 2 hours after Timestamp
}

// Fresh reports whether the signal still decides the direction. After that the
// built-in trend detection does.
func (s AISignal) Fresh() bool {
	if exp, err := time.Parse(time.RFC3339, s.Expires); err == nil {
		return time.Now().Before(exp)
	}
	ts, err := time.Parse(time.RFC3339, s.Timestamp)
	return err == nil && time.Since(ts) < 2*time.Hour
}

// ReloadSignal applies a signal file that has just been written.
func (g *GridStrategy) ReloadSignal() {
	g.opMu.Lock()
	defer g.opMu.Unlock()
	if g.autoTrend && g.running() {
		g.reloadAISignalIfChanged()
	}
}

// GridNotification is sent via EventBus for important events.
type GridNotification struct {
	Type      string  `json:"type"`       // "fill_open", "fill_close", "stop_loss", "emergency", "trend_change", "grid_rebuild", "volatility_pause", "volatility_resume"
	Pair      string  `json:"pair"`
	Price     float64 `json:"price"`
	Side      string  `json:"side"`
	Amount    float64 `json:"amount"`
	PnL       float64 `json:"pnl,omitempty"`
	Reason    string  `json:"reason,omitempty"`
	Direction string  `json:"direction,omitempty"`
	Trend     string  `json:"trend,omitempty"`
}

// rebuildCooldown limits how often price-driven rebuilds may happen.
const rebuildCooldown = 5 * time.Minute

// emergencyRetryDelay is the base wait between emergency close attempts.
var emergencyRetryDelay = time.Second

// breakoutCheckInterval limits position lookups while price is out of range.
const breakoutCheckInterval = 10 * time.Second

// gridOrder is a live order. Its price is kept here because a closing and an
// opening order can share a level.
type gridOrder struct {
	amount     float64
	price      float64
	side       exchange.OrderSide
	reduceOnly bool
}

// GridStrategy — geometric grid with AI trend, risk management, notifications.
type GridStrategy struct {
	strategy.BaseStrategy
	pair            string
	highPrice       float64
	lowPrice        float64
	gridLevels      int
	quantityPerGrid    float64
	dynamicSizing      bool
	dynamicMarginPct   float64
	direction       Direction
	effectiveDir    Direction
	leverage        int
	isSwap          bool
	orders          map[float64]string // price -> orderID
	activeOrders    map[string]gridOrder // orderID -> live order
	orphans         map[string]bool      // orders whose cancel failed
	profit          float64
	totalTrades     int

	// Geometric spacing
	spacingPct  float64 // current, adjusted for volatility
	baseSpacing float64 // configured
	gridPrices []float64

	// Trend detection (EMA fallback)
	autoTrend    bool
	trendTF      string
	emaFast      int
	emaSlow      int
	currentTrend Trend
	lastTrendChk time.Time

	// AI signal file
	aiSignalPath   string
	lastAISignal   *AISignal
	aiMu           sync.RWMutex
	lastAIFileCheck time.Time

	// ATR
	atrPeriod  int
	atrMult    float64
	currentATR float64

	// Equity cache
	equityCache    float64
	equityCacheAt  time.Time

	// opMu serializes everything that changes strategy state. Ticks, candles,
	// fills and the two poll loops all arrive on different goroutines. Exported
	// entry points and poll loops take it; internal methods assume it is held.
	// Lock order: opMu, then aiMu or gridMu.
	opMu sync.Mutex

	// gridMu guards orders and activeOrders
	gridMu sync.RWMutex
	autoRange  bool

	// Auto shift
	autoShift      bool
	shiftThreshold float64
	lastBuildPrice float64
	rebuildCount   int
	lastRebuild    time.Time
	lastBreakoutChk time.Time

	// Stop-loss
	stopLossPrice float64 // the relevant one of the two levels below
	stopLow       float64 // closes a long
	stopHigh      float64 // closes a short
	stopAnchor    bool    // stops only tighten while a position is open
	exchangeStop  bool    // also keep the stop on the exchange
	exStop        *exchangeStop // last one placed; nil = unknown
	exStopAlerted bool
	stopped       bool
	closePending  bool // stopped, but the position could not be closed yet

	// Trading rules of the pair, and the USDT put into it (0 = use quantityPerGrid)
	inst       exchange.Instrument
	marginUSDT float64
	maxPosition float64 // contracts allowed by marginUSDT

	// Loss limit of this grid alone, see capital.go
	maxLossPct    float64 // % of the invested amount, 0 = off
	lastPrice     float64
	adopted       float64   // unrealized PnL a position had when it was taken over
	lossBase      float64   // pnl the loss is counted from
	lossCheckedAt time.Time
	ledgerSince   time.Time // older fills are already in profit
	ledgerResumed bool

	stateReady bool // the previous state was read, so it may be overwritten

	// Net position, long positive
	netPos     float64
	entryPrice float64
	vanished   bool // the position just went to zero, see haltIfStopFired

	// Drawdown kill switch
	maxDrawdownPct float64
	startEquity   float64

	// Volatility filter
	volatilityFilter bool
	volMultiplier    float64
	avgATR           float64
	paused           bool
	startTime        time.Time
	maxRuntime       time.Duration

	// Independent AI signal polling (not dependent on OnTick)
	aiPollStop chan struct{}
	stopOnce   sync.Once

	// State file path (absolute)
	statePath string
}

func (g *GridStrategy) Name() string { return "grid" }

func (g *GridStrategy) Init(config map[string]interface{}, ex exchange.Exchange, bus *eventbus.EventBus) error {
	g.opMu.Lock()
	defer g.opMu.Unlock()
	g.InitBase("grid", ex, bus)

	g.pair = strategy.GetStringParam(config, "pair", "BTC-USDT")
	g.gridLevels = strategy.GetIntParam(config, "grid_levels", 15)
	g.quantityPerGrid = strategy.GetFloatParam(config, "quantity_per_grid", 0.001)
	g.dynamicSizing = strategy.GetBoolParam(config, "dynamic_sizing", false)
	g.dynamicMarginPct = strategy.GetFloatParam(config, "dynamic_margin_pct", 0.40)
	g.leverage = strategy.GetIntParam(config, "leverage", 3)

	g.marginUSDT = strategy.GetFloatParam(config, "margin_usdt", 0)
	if err := g.loadInstrument(); err != nil {
		return err
	}

	// Direction
	dirStr := strings.ToLower(strategy.GetStringParam(config, "direction", "auto"))
	g.direction = Direction(dirStr)
	g.autoTrend = g.direction == DirAuto
	g.effectiveDir = g.direction
	if g.autoTrend {
		g.effectiveDir = DirBoth
	}

	// Trend params
	g.trendTF = strategy.GetStringParam(config, "trend_timeframe", "4H")
	g.emaFast = strategy.GetIntParam(config, "ema_fast", 20)
	g.emaSlow = strategy.GetIntParam(config, "ema_slow", 50)

	// AI signal file path (default: same dir as binary)
	g.aiSignalPath = strategy.GetStringParam(config, "ai_signal_path", "ai_signal.json")

	// State file path — resolve to absolute based on executable directory
	if exe, err := os.Executable(); err == nil {
		g.statePath = filepath.Join(filepath.Dir(exe), "grid_state.json")
	} else {
		g.statePath = "grid_state.json"
	}
	g.statePath = strategy.GetStringParam(config, "state_path", g.statePath) // "" = no state file

	// Geometric spacing (%)
	g.spacingPct = strategy.GetFloatParam(config, "spacing_pct", 0)
	if g.spacingPct <= 0 {
		g.spacingPct = 1.5
	}
	g.baseSpacing = g.spacingPct

	// ATR
	g.autoRange = strategy.GetBoolParam(config, "auto_range", true)
	g.atrPeriod = strategy.GetIntParam(config, "atr_period", 14)
	g.atrMult = strategy.GetFloatParam(config, "atr_mult", 3.0)

	// Static range fallback
	g.highPrice = strategy.GetFloatParam(config, "high_price", 0)
	g.lowPrice = strategy.GetFloatParam(config, "low_price", 0)

	// Auto shift
	g.autoShift = strategy.GetBoolParam(config, "auto_shift", true)
	g.shiftThreshold = strategy.GetFloatParam(config, "shift_threshold", 2.0)

	// Stop-loss & drawdown
	g.stopAnchor = strategy.GetBoolParam(config, "stop_anchor", true)
	g.exchangeStop = strategy.GetBoolParam(config, "exchange_stop", true)
	g.maxDrawdownPct = strategy.GetFloatParam(config, "max_drawdown_pct", 0.10)
	g.maxLossPct = strategy.GetFloatParam(config, "max_loss_pct", g.maxDrawdownPct*100)

	// Volatility filter
	g.volatilityFilter = strategy.GetBoolParam(config, "volatility_filter", true)
	g.volMultiplier = strategy.GetFloatParam(config, "vol_multiplier", 2.5)

	// Max runtime
	hours := strategy.GetFloatParam(config, "max_runtime_hours", 168)
	g.maxRuntime = time.Duration(hours * float64(time.Hour))

	// Detect swap
	g.isSwap = strings.Contains(strings.ToUpper(g.pair), "-SWAP") ||
		strings.Contains(strings.ToUpper(g.pair), "-FUTURES")

	g.orders = make(map[float64]string)
	g.activeOrders = make(map[string]gridOrder)
	g.orphans = make(map[string]bool)
	g.aiPollStop = make(chan struct{})
	g.gridPrices = make([]float64, 0)
	g.startTime = time.Now()
	g.ledgerSince = g.startTime

	// Set leverage
	if g.isSwap {
		if okxEx, ok := g.Exchange().(*okx.OKXExchange); ok {
			if err := okxEx.SetLeverage(g.pair, g.leverage, "isolated"); err != nil {
				log.Warn().Err(err).Str("pair", g.pair).Msg("Failed to set leverage")
			}
		}
	}

	// Get starting equity
	g.startEquity = g.getEquity()

	// Take over whatever an earlier run left behind
	if err := g.refreshPosition(); err != nil {
		return err
	}
	g.restoreState()
	g.stateReady = true
	if err := g.cancelLeftovers(); err != nil {
		return err
	}

	if g.marginUSDT > 0 {
		if err := g.applyMargin(); err != nil {
			return err
		}
	} else if g.dynamicSizing { // based on available balance
		g.quantityPerGrid = g.calcQuantityPerGrid()
		log.Info().Float64("qty_per_grid", g.quantityPerGrid).Msg("Dynamic sizing enabled")
	}
	if g.quantityPerGrid < g.inst.MinSize {
		return fmt.Errorf("quantity_per_grid %v is below the minimum order of %v for %s", g.quantityPerGrid, g.inst.MinSize, g.pair)
	}

	// Calculate ATR & range
	if err := g.calculateATR(); err != nil {
		return fmt.Errorf("calculate ATR: %w", err)
	}
	if err := g.calculateRange(); err != nil {
		return fmt.Errorf("calculate range: %w", err)
	}

	g.startLedger(strategy.GetBoolParam(config, "reset_loss", false))

	// Stop-loss
	g.refreshStops()

	// Load AI signal if available, otherwise detect trend via EMA.
	// NOTE: loadAISignal/detectTrend may trigger rebuildGrid which places orders.
	// If so, skip the final placeGridOrders to avoid duplicate orders (BUG10).
	if g.autoTrend {
		if err := g.loadAISignal(); err != nil {
			log.Debug().Err(err).Msg("No AI signal file, using EMA trend detection")
			if err := g.detectTrend(); err != nil {
				log.Warn().Err(err).Msg("Initial trend detection failed")
			}
		}
	}

	g.calculateGridPrices()

	g.notify("grid_init", GridNotification{
		Type:      "grid_init",
		Pair:      g.pair,
		Direction: string(g.effectiveDir),
		Trend:     string(g.currentTrend),
		Reason:    fmt.Sprintf("Grid started: %s %s, levels=%d, spacing=%.1f%%, ATR=%s, SL=%s", g.effectiveDir, g.pair, g.gridLevels, g.spacingPct, g.px(g.currentATR), g.px(g.stopLossPrice)),
	})

	log.Info().
		Str("pair", g.pair).
		Float64("high", g.highPrice).
		Float64("low", g.lowPrice).
		Float64("stop_loss", g.stopLossPrice).
		Int("levels", g.gridLevels).
		Float64("spacing_pct", g.spacingPct).
		Str("direction", string(g.direction)).
		Str("effective_dir", string(g.effectiveDir)).
		Str("trend", string(g.currentTrend)).
		Float64("atr", g.currentATR).
		Float64("start_equity", g.startEquity).
		Float64("max_drawdown_pct", g.maxDrawdownPct*100).
		Bool("volatility_filter", g.volatilityFilter).
		Str("ai_signal_path", g.aiSignalPath).
		Msg("Grid strategy initialized")

	// Save initial state for crash recovery
	log.Info().Str("state_path", g.statePath).Msg("Saving initial grid state")
	if err := g.saveState(); err != nil {
		log.Warn().Err(err).Str("state_path", g.statePath).Msg("Failed to save initial grid state")
	} else {
		log.Info().Msg("Initial grid state saved successfully")
	}

	// Polling independent of OnTick/ticker. Both do nothing while the direction
	// is fixed; it can change later.
	go g.aiSignalPollLoop()
	go g.autoShiftPollLoop()

	go g.maintenanceLoop()
	g.syncExchangeStop() // protects a position carried over from before

	// Place initial grid orders — but only if rebuildGrid hasn't already
	// placed them during loadAISignal/detectTrend above (BUG10 fix).
	if len(g.activeOrders) > 0 {
		log.Info().Int("existing_orders", len(g.activeOrders)).Msg("Grid orders already placed during Init (AI/trend), skipping duplicate placeGridOrders")
		return nil
	}
	if err := g.placeGridOrders(); err != nil {
		return err
	}
	return g.saveState()
}

// ── AI Signal File ──

func (g *GridStrategy) loadAISignal() error {
	g.aiMu.Lock()
	defer g.aiMu.Unlock()

	data, err := os.ReadFile(g.aiSignalPath)
	if err != nil {
		return err
	}

	var sig AISignal
	if err := json.Unmarshal(data, &sig); err != nil {
		return err
	}

	// ── Skip if timestamp unchanged (same signal, no reload) ──
	if g.lastAISignal != nil && g.lastAISignal.Timestamp == sig.Timestamp {
		log.Debug().
			Str("timestamp", sig.Timestamp).
			Msg("AI signal timestamp unchanged, skipping")
		return nil
	}

	// Validate timestamp (must be within 12 hours)
	ts, err := time.Parse(time.RFC3339, sig.Timestamp)
	if sig.Expires != "" && !sig.Fresh() || sig.Expires == "" && err == nil && time.Since(ts) > 12*time.Hour {
		return fmt.Errorf("AI signal too old: %s", sig.Timestamp)
	}

	prevDir := g.effectiveDir
	prevSignalTS := ""
	if g.lastAISignal != nil {
		prevSignalTS = g.lastAISignal.Timestamp
	}
	g.lastAISignal = &sig

	// Apply AI direction if confidence >= 0.6
	if sig.Confidence >= 0.6 {
		switch strings.ToLower(sig.Direction) {
		case "long", "bullish", "buy":
			g.currentTrend = TrendUp
			g.effectiveDir = DirLong
		case "short", "bearish", "sell":
			g.currentTrend = TrendDown
			g.effectiveDir = DirShort
		default:
			g.currentTrend = TrendSide
			g.effectiveDir = DirBoth
		}
	} else {
		// Low confidence → sideways / both
		g.currentTrend = TrendSide
		g.effectiveDir = DirBoth
	}

	log.Info().
		Str("ai_direction", sig.Direction).
		Float64("confidence", sig.Confidence).
		Str("reason", sig.Reason).
		Str("effective_dir", string(g.effectiveDir)).
		Str("prev_ts", prevSignalTS).
		Str("new_ts", sig.Timestamp).
		Msg("AI signal loaded")

	if prevDir != g.effectiveDir {
		g.refreshStops()
	}

	// Update stop-loss from AI signal if provided
	// A hint only widens the stop, so it must not override an open position's.
	if sig.StopHint > 0 && g.netPos == 0 {
		if g.effectiveDir == DirShort && sig.StopHint > g.stopHigh {
			g.stopHigh = sig.StopHint
		} else if g.effectiveDir == DirLong && (sig.StopHint < g.stopLow || g.stopLow == 0) {
			g.stopLow = sig.StopHint
		}
		g.updateStopLossPrice()
	}

	// Rebuild grid if direction changed
	if prevDir != "" && prevDir != g.effectiveDir {
		g.notify("trend_change", GridNotification{
			Type:      "trend_change",
			Pair:      g.pair,
			Direction: string(g.effectiveDir),
			Trend:     string(g.currentTrend),
			Reason:    fmt.Sprintf("AI趋势变化: %s→%s (%s)", prevDir, g.effectiveDir, sig.Reason),
		})
		return g.rebuildGrid("ai_signal_change")
	}

	return nil
}

// aiSignalPollLoop independently polls ai_signal.json every 5 minutes.
// This ensures direction changes are detected even if OnTick stops firing
// (e.g., public WS ticker disconnect).
func (g *GridStrategy) aiSignalPollLoop() {
	ticker := time.NewTicker(5 * time.Minute)
	defer ticker.Stop()

	// Initial check after 30s (let startup settle)
	select {
	case <-time.After(30 * time.Second):
	case <-g.aiPollStop:
		return
	}

	for {
		select {
		case <-ticker.C:
			g.opMu.Lock()
			if g.autoTrend && g.running() {
				g.reloadAISignalIfChanged()
			}
			g.opMu.Unlock()
		case <-g.aiPollStop:
			log.Info().Msg("[AI poll] goroutine stopped")
			return
		}
	}
}

// autoShiftPollLoop independently checks price deviation via REST GetTicker every 2 minutes.
// This ensures grid auto-shifts even if OnTick stops firing (public WS disconnect).
func (g *GridStrategy) autoShiftPollLoop() {
	pollTicker := time.NewTicker(2 * time.Minute)
	defer pollTicker.Stop()

	// Initial check after 60s (let startup settle)
	select {
	case <-time.After(60 * time.Second):
	case <-g.aiPollStop:
		return
	}

	for {
		select {
		case <-pollTicker.C:
			g.opMu.Lock()
			auto := g.autoTrend
			g.opMu.Unlock()
			if !auto {
				continue
			}
			tk, err := g.Exchange().GetTicker(g.pair)
			if err != nil {
				log.Debug().Err(err).Msg("[autoShift poll] GetTicker failed")
				continue
			}
			g.opMu.Lock()
			if g.running() {
				g.shiftIfDeviated(tk.Last, "auto_shift_poll")
			}
			g.opMu.Unlock()
		case <-g.aiPollStop:
			log.Info().Msg("[autoShift poll] goroutine stopped")
			return
		}
	}
}

// running reports whether the grid may place orders.
func (g *GridStrategy) running() bool {
	return !g.stopped && !g.paused && g.IsActive()
}

// reloadAISignalIfChanged loads the signal file when its timestamp differs
// from the last one applied.
func (g *GridStrategy) reloadAISignalIfChanged() {
	raw, err := os.ReadFile(g.aiSignalPath)
	if err != nil {
		log.Debug().Err(err).Msg("AI signal file read failed")
		return
	}
	var peek struct {
		Timestamp string `json:"timestamp"`
	}
	if err := json.Unmarshal(raw, &peek); err != nil {
		log.Warn().Err(err).Msg("AI signal file is not valid JSON")
		return
	}
	g.aiMu.RLock()
	unchanged := g.lastAISignal != nil && g.lastAISignal.Timestamp == peek.Timestamp
	g.aiMu.RUnlock()
	if unchanged {
		return
	}
	if err := g.loadAISignal(); err != nil {
		log.Warn().Err(err).Msg("AI signal reload failed")
	}
}

// shiftIfDeviated re-centers the grid once price drifts past the threshold.
func (g *GridStrategy) shiftIfDeviated(price float64, reason string) {
	if !g.autoShift || g.lastBuildPrice <= 0 || g.inRebuildCooldown() {
		return
	}
	deviation := math.Abs(price-g.lastBuildPrice) / g.lastBuildPrice * 100
	if deviation <= g.shiftThreshold {
		return
	}
	log.Info().Float64("deviation_pct", deviation).Float64("current", price).Float64("build_price", g.lastBuildPrice).Msg("Price shifted, rebuilding grid")
	if err := g.rebuildGrid(reason); err != nil {
		log.Error().Err(err).Str("reason", reason).Msg("Grid rebuild failed")
	}
}

func (g *GridStrategy) inRebuildCooldown() bool {
	return time.Since(g.lastRebuild) < rebuildCooldown
}

func (g *GridStrategy) saveAISignal(dir, reason string, confidence float64) error {
	sig := AISignal{
		Direction:  dir,
		Confidence: confidence,
		Reason:     reason,
		Timestamp:  time.Now().UTC().Format(time.RFC3339),
	}
	data, err := json.MarshalIndent(sig, "", "  ")
	if err != nil {
		return err
	}
	// Ensure directory exists
	dirPath := filepath.Dir(g.aiSignalPath)
	if dirPath != "." && dirPath != "" {
		os.MkdirAll(dirPath, 0755)
	}
	return os.WriteFile(g.aiSignalPath, data, 0644)
}

// ── Notification via EventBus ──

func (g *GridStrategy) notify(notifType string, data GridNotification) {
	if g.GetBus() != nil {
		g.GetBus().Publish(eventbus.TopicStrategy, data)
	}
	log.Info().
		Str("notif_type", notifType).
		Str("pair", data.Pair).
		Str("reason", data.Reason).
		Msg("Grid notification sent")
}

// ── Core Methods ──

func (g *GridStrategy) calculateATR() error {
	candles, err := g.Exchange().GetCandles(exchange.CandleRequest{
		Pair:      g.pair,
		Timeframe: g.trendTF,
		Limit:     g.atrPeriod + 30,
	})
	if err != nil {
		return err
	}

	g.currentATR = calcATR(candles, g.atrPeriod)

	// The baseline comes from the candles before the current window: including
	// them would hide the very spike it is compared against.
	g.avgATR = g.currentATR
	if older := len(candles) - g.atrPeriod; older > g.atrPeriod {
		g.avgATR = calcATR(candles[:older], older-1)
	}

	return nil
}

func (g *GridStrategy) calculateRange() error {
	ticker, err := g.Exchange().GetTicker(g.pair)
	if err != nil {
		return err
	}

	if g.autoRange && g.currentATR > 0 {
		halfRange := g.currentATR * g.atrMult
		g.highPrice = g.roundPrice(ticker.Last + halfRange)
		g.lowPrice = g.roundPrice(ticker.Last - halfRange)
	} else if g.highPrice == 0 || g.lowPrice == 0 {
		g.highPrice = g.roundPrice(ticker.Last * 1.06)
		g.lowPrice = g.roundPrice(ticker.Last * 0.94)
	}

	g.lastBuildPrice = ticker.Last
	return nil
}

func (g *GridStrategy) calculateGridPrices() {
	g.gridPrices = make([]float64, 0, g.gridLevels)
	ratio := 1 + g.spacingPct/100

	// Center grid around current price for better coverage
	// Use ticker if available, otherwise midpoint of range
	center := g.lastBuildPrice
	if center <= 0 {
		center = (g.lowPrice + g.highPrice) / 2
	}

	// Place levels below center (buy zone)
	lowPrices := make([]float64, 0)
	price := center / ratio
	for i := 0; i < g.gridLevels/2; i++ {
		p := g.roundPrice(price)
		if p >= g.lowPrice {
			lowPrices = append(lowPrices, p)
		}
		price = price / ratio
	}

	// Place levels above center (sell zone)
	highPrices := make([]float64, 0)
	price = center * ratio
	for i := 0; i < g.gridLevels/2; i++ {
		p := g.roundPrice(price)
		if p <= g.highPrice {
			highPrices = append(highPrices, p)
		}
		price = price * ratio
	}

	// Also include center itself
	centerRounded := g.roundPrice(center)
	g.gridPrices = append(g.gridPrices, lowPrices...)
	g.gridPrices = append(g.gridPrices, centerRounded)
	g.gridPrices = append(g.gridPrices, highPrices...)

	// Deduplicate and sort
	seen := make(map[float64]bool)
	unique := make([]float64, 0, len(g.gridPrices))
	for _, p := range g.gridPrices {
		if !seen[p] {
			seen[p] = true
			unique = append(unique, p)
		}
	}
	// Sort ascending
	sort.Float64s(unique)
	g.gridPrices = unique

	if len(g.gridPrices) == 0 {
		log.Warn().Float64("low", g.lowPrice).Float64("high", g.highPrice).Msg("Grid produced 0 levels, skipping")
		return
	}
	log.Info().
		Int("levels", len(g.gridPrices)).
		Float64("spacing_pct", g.spacingPct).
		Float64("lowest", g.gridPrices[0]).
		Float64("highest", g.gridPrices[len(g.gridPrices)-1]).
		Msg("Geometric grid prices calculated")
}

// ── Multi-Indicator Trend Detection ──

// trendScore holds individual indicator signals and the composite score.
type trendScore struct {
	EMAAlignment int     // -1/0/+1  (bearish/neutral/bullish)
	EMACross     int     // -1/0/+1  (death cross/neutral/golden cross)
	RSI          int     // -1/0/+1  (overbought/neutral/oversold → contrarian)
	MACD         int     // -1/0/+1
	SuperTrend   int     // -1/0/+1
	Volume       int     // -1/0/+1  (volume rising on bear/bull candle)
	Total        int     // composite: sum of above (-6 to +6)
	Confidence   float64 // 0.0 - 1.0
	Reason       string
}

// calcTrendScore evaluates multiple indicators and returns a composite score.
func (g *GridStrategy) calcTrendScore() (*trendScore, error) {
	// Fetch enough candles for all indicators (EMA200 needs 200+)
	candles, err := g.Exchange().GetCandles(exchange.CandleRequest{
		Pair:      g.pair,
		Timeframe: g.trendTF,
		Limit:     220,
	})
	if err != nil {
		return nil, err
	}
	if len(candles) < 100 {
		return nil, fmt.Errorf("not enough candles: %d", len(candles))
	}

	closes := make([]float64, len(candles))
	highs := make([]float64, len(candles))
	lows := make([]float64, len(candles))
	volumes := make([]float64, len(candles))
	for i, c := range candles {
		closes[i] = c.Close
		highs[i] = c.High
		lows[i] = c.Low
		volumes[i] = c.Volume
	}

	sc := &trendScore{}
	var reasons []string
	n := len(closes)
	lastClose := closes[n-1]

	// ── 1. EMA Alignment (20/50/200) ──
	ema20 := calcEMA(closes, 20)
	ema50 := calcEMA(closes, 50)
	ema200 := calcEMA(closes, 200)

	if ema20 > ema50 && ema50 > ema200 {
		sc.EMAAlignment = 1
		reasons = append(reasons, "EMA多头排列")
	} else if ema20 < ema50 && ema50 < ema200 {
		sc.EMAAlignment = -1
		reasons = append(reasons, "EMA空头排列")
	} else {
		sc.EMAAlignment = 0
		reasons = append(reasons, "EMA交叉")
	}

	// ── 2. EMA Cross (fast vs slow momentum) ──
	emaFast := calcEMA(closes, g.emaFast)
	emaSlow := calcEMA(closes, g.emaSlow)
	ratio := (emaFast - emaSlow) / emaSlow
	threshold := 0.003
	if ratio > threshold {
		sc.EMACross = 1
	} else if ratio < -threshold {
		sc.EMACross = -1
	}

	// ── 3. RSI (14-period) ──
	rsi := calcRSI(closes, 14)
	if rsi < 30 {
		sc.RSI = 1  // oversold → potential bounce up
		reasons = append(reasons, fmt.Sprintf("RSI超卖(%.0f)", rsi))
	} else if rsi > 70 {
		sc.RSI = -1 // overbought → potential drop
		reasons = append(reasons, fmt.Sprintf("RSI超买(%.0f)", rsi))
	} else {
		sc.RSI = 0
	}

	// ── 4. MACD ──
	_, _, hist := calcMACD(closes, 12, 26, 9)
	if hist > 0 {
		sc.MACD = 1
		if len(reasons) < 8 {
			reasons = append(reasons, fmt.Sprintf("MACD多头(%.5g)", hist))
		}
	} else if hist < 0 {
		sc.MACD = -1
		if len(reasons) < 8 {
			reasons = append(reasons, fmt.Sprintf("MACD空头(%.5g)", hist))
		}
	}

	// ── 5. SuperTrend (10, ATR×3) ──
	stDir, stVal := calcSuperTrend(highs, lows, closes, 10, 3.0)
	if stDir == 1 {
		sc.SuperTrend = 1
		reasons = append(reasons, fmt.Sprintf("SuperTrend多头(%.6g)", stVal))
	} else {
		sc.SuperTrend = -1
		reasons = append(reasons, fmt.Sprintf("SuperTrend空头(%.6g)", stVal))
	}

	// ── 6. Volume trend ──
	volRecent := sliceAvg(volumes[n-5:])
	volPrior := sliceAvg(volumes[n-20 : n-5])
	if volRecent > volPrior*1.3 {
		// Volume rising → confirm candle direction
		if closes[n-1] > closes[n-2] {
			sc.Volume = 1
			reasons = append(reasons, "放量上涨")
		} else {
			sc.Volume = -1
			reasons = append(reasons, "放量下跌")
		}
	}

	// ── Composite score ──
	sc.Total = sc.EMAAlignment + sc.EMACross + sc.RSI + sc.MACD + sc.SuperTrend + sc.Volume

	// Confidence: absolute score / 6
	absScore := math.Abs(float64(sc.Total))
	sc.Confidence = math.Min(absScore/6.0, 1.0)
	if sc.Confidence < 0.33 {
		sc.Confidence = 0.33 // minimum confidence if any signal exists
	}

	// Direction label
	dirLabel := "neutral"
	if sc.Total >= 2 {
		dirLabel = "long"
	} else if sc.Total <= -2 {
		dirLabel = "short"
	}

	sc.Reason = fmt.Sprintf("程序判断: %s (得分%d/6, %s, EMA20=%.6g/50=%.6g/200=%.6g, RSI=%.0f, MACD=%.6g, ST=%.6g, 价格=%.6g)",
		dirLabel, sc.Total, strings.Join(reasons, ", "),
		ema20, ema50, ema200, rsi, hist, stVal, lastClose)

	return sc, nil
}

// detectTrend evaluates multiple indicators and updates grid direction.
// This is the programmatic fallback when AI signal is stale/absent.
func (g *GridStrategy) detectTrend() error {
	sc, err := g.calcTrendScore()
	if err != nil {
		return err
	}

	prevDir := g.effectiveDir
	prevTrend := g.currentTrend

	// Determine direction from composite score
	switch {
	case sc.Total >= 2:
		g.currentTrend = TrendUp
		g.effectiveDir = DirLong
	case sc.Total <= -2:
		g.currentTrend = TrendDown
		g.effectiveDir = DirShort
	default:
		g.currentTrend = TrendSide
		g.effectiveDir = DirBoth
	}

	g.lastTrendChk = time.Now()

	if prevDir != g.effectiveDir {
		g.refreshStops()
	}

	log.Info().
		Int("score", sc.Total).
		Float64("confidence", sc.Confidence).
		Str("direction", string(g.effectiveDir)).
		Str("reason", sc.Reason).
		Msg("Programmatic trend check")

	// Rebuild grid if direction changed
	if prevTrend != "" && (prevDir != g.effectiveDir || prevTrend != g.currentTrend) {
		g.notify("trend_change", GridNotification{
			Type:      "trend_change",
			Pair:      g.pair,
			Trend:     string(g.currentTrend),
			Direction: string(g.effectiveDir),
			Reason:    fmt.Sprintf("程序趋势变化: %s→%s (%s)", prevDir, g.effectiveDir, sc.Reason),
		})
		return g.rebuildGrid("program_trend_change")
	}

	return nil
}

func (g *GridStrategy) placeGridOrders() error {
	ticker, err := g.Exchange().GetTicker(g.pair)
	if err != nil {
		return err
	}

	log.Info().
		Float64("price", ticker.Last).
		Str("direction", string(g.effectiveDir)).
		Int("grid_levels", len(g.gridPrices)).
		Msg("Placing geometric grid orders")

	// Collect orders for batch placement
	batchReqs := g.closeOrders(ticker.Last)

	for _, price := range g.gridPrices {
		var side exchange.OrderSide
		shouldPlace := false

		switch g.effectiveDir {
		case DirLong:
			if price < ticker.Last {
				side = exchange.Buy
				shouldPlace = true
			}
		case DirShort:
			if price > ticker.Last {
				side = exchange.Sell
				shouldPlace = true
			}
		case DirBoth:
			if price >= ticker.Last {
				side = exchange.Sell
			} else {
				side = exchange.Buy
			}
			shouldPlace = true
		}

		if shouldPlace {
			batchReqs = append(batchReqs, exchange.OrderRequest{
				Pair:       g.pair,
				Side:       side,
				Type:       exchange.OrderLimit,
				Price:      price,
				Amount:     g.quantityPerGrid,
				ReduceOnly: false,
				ClientID:   newClientID(),
			})
		}
	}

	return g.placeOrders(g.limitExposure(batchReqs, ticker.Last))
}

func (g *GridStrategy) placeOrders(batchReqs []exchange.OrderRequest) error {
	if len(batchReqs) == 0 {
		log.Info().Msg("No grid orders to place")
		return nil
	}

	orders, err := g.Exchange().BatchPlaceOrders(batchReqs)
	g.trackOrders(orders)
	if err != nil {
		log.Warn().Err(err).Int("placed", len(orders)).Msg("Batch placement failed, placing the rest one by one")
		if err := g.placeMissingOrders(batchReqs); err != nil {
			return err
		}
	}

	log.Info().Int("requested", len(batchReqs)).Int("batch_placed", len(orders)).Msg("Grid orders placed")
	return nil
}

// trackOrders records placed orders by their own price: rejected orders are
// omitted from batch results, so indices do not line up with the request.
func (g *GridStrategy) trackOrders(orders []*exchange.Order) {
	g.gridMu.Lock()
	defer g.gridMu.Unlock()
	for _, order := range orders {
		g.orders[order.Price] = order.ID
		g.activeOrders[order.ID] = gridOrder{amount: order.Amount, price: order.Price, side: order.Side, reduceOnly: order.ReduceOnly}
	}
}

// placeMissingOrders finishes a failed batch. The failure may be a timeout on a
// request OKX did execute, so it checks which orders are live before retrying
// instead of risking duplicates.
func (g *GridStrategy) placeMissingOrders(reqs []exchange.OrderRequest) error {
	live, err := g.Exchange().GetOpenOrders(g.pair)
	if err != nil {
		return fmt.Errorf("batch failed and live orders are unknown, not retrying: %w", err)
	}
	liveBy := make(map[string]*exchange.Order, len(live))
	for i := range live {
		liveBy[live[i].ClientID] = &live[i]
	}
	for _, req := range reqs {
		if o, ok := liveBy[req.ClientID]; ok {
			o.ReduceOnly = req.ReduceOnly
			g.trackOrders([]*exchange.Order{o})
			continue
		}
		req.ClientID = newClientID()
		g.placeOrder(req)
	}
	return nil
}

// placeOrderAt places a limit order; amount 0 means the grid quantity.
func (g *GridStrategy) placeOrderAt(price float64, side exchange.OrderSide, reduceOnly bool, amount float64) {
	if amount <= 0 {
		amount = g.quantityPerGrid
	}
	if !reduceOnly && amount > g.room(side) {
		log.Info().Float64("price", price).Str("side", string(side)).Msg("Order skipped: position is at the limit for the invested amount")
		return
	}
	g.placeOrder(exchange.OrderRequest{
		Pair:       g.pair,
		Side:       side,
		Type:       exchange.OrderLimit,
		Price:      price,
		Amount:     amount,
		ReduceOnly: reduceOnly,
		ClientID:   newClientID(),
	})
}

func (g *GridStrategy) placeOrder(req exchange.OrderRequest) {
	order, err := g.Exchange().PlaceOrder(req)
	if err != nil {
		log.Error().Float64("price", req.Price).Str("side", string(req.Side)).Bool("ro", req.ReduceOnly).Err(err).Msg("order failed")
		return
	}
	order.ReduceOnly = req.ReduceOnly
	g.trackOrders([]*exchange.Order{order})
	log.Debug().Float64("price", req.Price).Str("side", string(req.Side)).Str("id", order.ID).Msg("order placed")
}

// hasOpeningOrder reports whether a level already holds an opening order, as it
// may after a rebuild. A second one would double the exposure of that level.
func (g *GridStrategy) hasOpeningOrder(price float64, side exchange.OrderSide) bool {
	g.gridMu.RLock()
	defer g.gridMu.RUnlock()
	for _, o := range g.activeOrders {
		if o.price == price && o.side == side && !o.reduceOnly {
			return true
		}
	}
	return false
}

// OnTick — stop-loss, drawdown, auto-shift, AI signal reload.
func (g *GridStrategy) OnTick(ticker exchange.Ticker) {
	g.opMu.Lock()
	defer g.opMu.Unlock()
	if g.stopped || !g.IsActive() {
		return
	}

	if ticker.Last > 0 {
		g.lastPrice = ticker.Last
	}

	// Risk checks run even while paused: a volatility pause cancels orders but
	// keeps the position open.

	// ── Stop-loss check ──
	if g.stopHit(ticker.Last) {
		log.Warn().Float64("price", ticker.Last).Float64("stop_low", g.stopLow).Float64("stop_high", g.stopHigh).Float64("net_position", g.netPos).Msg("STOP-LOSS triggered!")
		g.emergencyClose("stop_loss")
		return
	}

	// ── Loss limit ──
	if g.isSwap {
		if g.lossLimitHit() {
			log.Warn().Float64("loss", g.loss()).Float64("capital", g.capital()).Float64("max_loss_pct", g.maxLossPct).Msg("LOSS LIMIT reached!")
			g.emergencyClose(fmt.Sprintf("亏损 %.2f USDT，达到本网格上限（投入 %.2f 的 %.4g%%）", g.loss(), g.capital(), g.maxLossPct))
			return
		}
	} else if g.accountDrawdownHit() {
		g.emergencyClose("max_drawdown")
		return
	}

	// ── Max runtime ──
	if g.maxRuntime > 0 && time.Since(g.startTime) > g.maxRuntime {
		log.Info().Msg("Max runtime reached, closing grid")
		g.emergencyClose("max_runtime")
		return
	}

	if g.paused {
		return
	}

	// ── AI signal reload check (every 5 min) ──
	if g.autoTrend && time.Since(g.lastAIFileCheck) > 5*time.Minute {
		g.lastAIFileCheck = time.Now()
		g.reloadAISignalIfChanged()
	}

	// ── Auto shift ──
	g.shiftIfDeviated(ticker.Last, "auto_shift")

	// ── Breakout detection ──
	g.handleBreakout(ticker.Last)
}

// OnCandle — trend check, volatility filter, ATR update.
func (g *GridStrategy) OnCandle(candle exchange.Candle) {
	g.opMu.Lock()
	defer g.opMu.Unlock()
	if g.stopped || !g.IsActive() {
		return
	}
	if candle.Pair != "" && candle.Pair != g.pair {
		return
	}

	if time.Since(g.lastTrendChk) > 30*time.Minute {
		g.lastTrendChk = time.Now()
		_ = g.calculateATR()

		// Volatility filter
		if g.volatilityFilter && g.avgATR > 0 {
			if g.currentATR > g.avgATR*g.volMultiplier {
				if !g.paused {
					log.Warn().
						Float64("atr", g.currentATR).
						Float64("avg_atr", g.avgATR).
						Msg("Volatility spike, PAUSING grid")
					g.notify("volatility_pause", GridNotification{
						Type:   "volatility_pause",
						Pair:   g.pair,
						Reason: fmt.Sprintf("波动率飙升暂停 (ATR=%s, 均值=%s)", g.px(g.currentATR), g.px(g.avgATR)),
					})
					g.pauseGrid()
				}
				return
			} else if g.paused {
				log.Info().Msg("Volatility normalized, RESUMING grid")
				g.notify("volatility_resume", GridNotification{
					Type:   "volatility_resume",
					Pair:   g.pair,
					Reason: "波动率恢复正常，网格恢复",
				})
				g.resumeGrid()
			}
		}

		// Trend detection: use AI if fresh, otherwise programmatic
		if g.autoTrend {
			g.aiMu.RLock()
			aiSignal := g.lastAISignal
			g.aiMu.RUnlock()

			useAI := aiSignal != nil && aiSignal.Fresh()
			if !useAI {
				// AI signal absent or stale → programmatic multi-indicator check
				_ = g.detectTrend()
			}
		}

		g.refreshStops()

		g.syncExchangeStop()

		// Dynamic spacing adjustment
		g.adjustSpacing()
	}
}

// OnFill handles order fills with grid cycling + notifications.
func (g *GridStrategy) OnFill(trade exchange.Trade) {
	g.opMu.Lock()
	defer g.opMu.Unlock()
	if !g.IsActive() {
		return
	}
	g.gridMu.Lock()
	filled, ok := g.activeOrders[trade.OrderID]
	if !ok || !g.running() {
		g.gridMu.Unlock()
		g.recordUntracked(trade)
		return
	}
	filledPrice := filled.price
	delete(g.activeOrders, trade.OrderID)
	if g.orders[filledPrice] == trade.OrderID {
		delete(g.orders, filledPrice)
	}
	g.gridMu.Unlock()

	amount := trade.Amount
	if amount <= 0 {
		amount = g.quantityPerGrid
	}

	// The position decides how much may be ordered next
	if err := g.refreshPosition(); err != nil {
		log.Warn().Err(err).Msg("Position refresh after fill failed, will retry")
		if trade.Side == exchange.Sell {
			g.netPos -= amount
		} else {
			g.netPos += amount
		}
	}

	// Determine if this is an opening or closing fill
	isOpen := true
	if g.effectiveDir == DirLong {
		isOpen = trade.Side == exchange.Buy // buy=open, sell=close
	} else if g.effectiveDir == DirShort {
		isOpen = trade.Side == exchange.Sell // sell=open, buy=close
	} else {
		// DirBoth: either side can open or close; only closing realizes PnL
		isOpen = trade.PnL == 0
	}

	switch g.effectiveDir {
	case DirLong:
		g.handleLongFill(trade, filledPrice)
	case DirShort:
		g.handleShortFill(trade, filledPrice)
	default:
		g.handleBothFill(trade, filledPrice)
	}

	// Send notification
	notifType := "fill_open"
	var side string
	if !isOpen {
		notifType = "fill_close"
		if g.effectiveDir == DirShort {
			side = "平空"
		} else if g.effectiveDir == DirBoth {
			// DirBoth: Buy close = 平空(closed short), Sell close = 平多(closed long)
			if trade.Side == exchange.Buy {
				side = "平空"
			} else {
				side = "平多"
			}
		} else {
			side = "平多"
		}
	} else {
		if g.effectiveDir == DirShort {
			side = "开空"
		} else if g.effectiveDir == DirBoth {
			// DirBoth: Sell open = 开空, Buy open = 开多
			if trade.Side == exchange.Sell {
				side = "开空"
			} else {
				side = "开多"
			}
		} else {
			side = "开多"
		}
	}

	// Calculate net profit for this fill using actual fee from exchange
	fillFee := trade.Fee // negative = you pay
	fillPnL := trade.PnL // only non-zero for closing orders
	netProfit := fillPnL + fillFee // gross PnL minus fee

	// Accumulate real profit (closing fills have actual PnL, opening fills just have fee)
	g.profit += netProfit
	g.totalTrades++

	g.notify(notifType, GridNotification{
		Type:      notifType,
		Pair:      g.pair,
		Price:     filledPrice,
		Side:      side,
		Amount:    amount,
		PnL:       math.Round(g.profit*100) / 100,
		Reason:    fmt.Sprintf("网格成交 %s %.4f @ %s | 本次净利: %.4f (PnL:%.4f Fee:%.4f) | 累计利润: %.2f | 第%d次", side, amount, g.px(filledPrice), netProfit, fillPnL, fillFee, g.profit, g.totalTrades),
		Direction: string(g.effectiveDir),
	})

	// The position changed, so the stop on the exchange may have to as well
	g.syncExchangeStop()

	// Persist state after each fill
	if err := g.saveState(); err != nil {
		log.Debug().Err(err).Msg("Failed to save grid state after fill")
	}
}

func (g *GridStrategy) findNextLevelUp(price float64) float64 {
	ratio := 1 + g.spacingPct/100
	next := g.roundPrice(price * ratio)
	if next > g.highPrice {
		return 0
	}
	return next
}

func (g *GridStrategy) findNextLevelDown(price float64) float64 {
	ratio := 1 + g.spacingPct/100
	prev := g.roundPrice(price / ratio)
	if prev < g.lowPrice {
		return 0
	}
	return prev
}

func (g *GridStrategy) handleLongFill(trade exchange.Trade, filledPrice float64) {
	if trade.Side == exchange.Buy {
		sellPrice := g.findNextLevelUp(filledPrice)
		if sellPrice > 0 {
			g.placeOrderAt(sellPrice, exchange.Sell, true, trade.Amount)
			log.Info().
				Float64("buy", filledPrice).
				Float64("sell_close", sellPrice).
				Msg("Long: buy filled → sell close placed")
		}
	} else {
		buyPrice := g.findNextLevelDown(filledPrice)
		if buyPrice > 0 && !g.hasOpeningOrder(buyPrice, exchange.Buy) {
			g.placeOrderAt(buyPrice, exchange.Buy, false, 0)
			log.Info().
				Float64("sell_close", filledPrice).
				Float64("new_buy", buyPrice).
				Msg("Long: sell filled → new buy placed")
		}
	}
}

func (g *GridStrategy) handleShortFill(trade exchange.Trade, filledPrice float64) {
	if trade.Side == exchange.Sell {
		buyPrice := g.findNextLevelDown(filledPrice)
		if buyPrice > 0 {
			g.placeOrderAt(buyPrice, exchange.Buy, true, trade.Amount)
			log.Info().
				Float64("sell", filledPrice).
				Float64("buy_close", buyPrice).
				Msg("Short: sell filled → buy close placed")
		}
	} else {
		sellPrice := g.findNextLevelUp(filledPrice)
		if sellPrice > 0 && !g.hasOpeningOrder(sellPrice, exchange.Sell) {
			g.placeOrderAt(sellPrice, exchange.Sell, false, 0)
			log.Info().
				Float64("buy_close", filledPrice).
				Float64("new_sell", sellPrice).
				Msg("Short: buy filled → new sell placed")
		}
	}
}

// handleBothFill keeps a neutral grid cycling: a sell at one level is followed
// by a buy one level down, and a buy by a sell one level up, indefinitely.
//
// The orders are deliberately not reduce-only. Positions are held in net mode,
// so the opposite order already closes whatever is open, while a reduce-only
// one is rejected as soon as the net position is flat. One order per level
// bounds the position by the number of levels.
func (g *GridStrategy) handleBothFill(trade exchange.Trade, filledPrice float64) {
	side, step := exchange.Buy, -1
	if trade.Side == exchange.Buy {
		side, step = exchange.Sell, 1
	}
	price := g.adjacentLevel(filledPrice, step)
	if price == 0 {
		return // outermost level
	}
	g.gridMu.RLock()
	_, occupied := g.orders[price]
	g.gridMu.RUnlock()
	if occupied {
		return
	}
	g.placeOrderAt(price, side, false, 0)
	log.Info().
		Float64("filled", filledPrice).
		Str("next_side", string(side)).
		Float64("next_price", price).
		Msg("Both: fill → opposite order placed")
}

// adjacentLevel returns the grid level step places from price, or 0 if there is
// none. It uses the actual levels, as recomputing them drifts through rounding.
func (g *GridStrategy) adjacentLevel(price float64, step int) float64 {
	nearest := -1
	for i, p := range g.gridPrices {
		if nearest < 0 || math.Abs(p-price) < math.Abs(g.gridPrices[nearest]-price) {
			nearest = i
		}
	}
	if i := nearest + step; nearest >= 0 && i >= 0 && i < len(g.gridPrices) {
		return g.gridPrices[i]
	}
	return 0
}

// cancelAllOrders cancels every tracked order, returning how many were
// cancelled. Failures are kept as orphans and retried by the maintenance loop.
func (g *GridStrategy) cancelAllOrders() int {
	g.gridMu.Lock()
	ids := make([]string, 0, len(g.activeOrders))
	for id := range g.activeOrders {
		ids = append(ids, id)
	}
	g.orders = make(map[float64]string)
	g.activeOrders = make(map[string]gridOrder)
	g.gridMu.Unlock()

	cancelled := 0
	for _, id := range ids {
		if err := g.Exchange().CancelOrder(g.pair, id); err != nil {
			log.Error().Str("id", id).Err(err).Msg("cancel failed, will retry")
			g.orphans[id] = true
		} else {
			cancelled++
		}
	}
	return cancelled
}

func (g *GridStrategy) pauseGrid() {
	g.paused = true
	g.cancelAllOrders()
	log.Warn().Msg("Grid PAUSED")
}

func (g *GridStrategy) resumeGrid() {
	g.paused = false
	// Price and direction may have moved during the pause, so start fresh.
	if err := g.rebuildGrid("resume"); err != nil {
		log.Error().Err(err).Msg("Grid rebuild on resume failed")
	}
	log.Info().Msg("Grid RESUMED")
}

func (g *GridStrategy) emergencyClose(reason string) error {
	g.stopped = true
	g.cancelAllOrders()

	defer func() {
		if err := g.saveState(); err != nil {
			log.Warn().Err(err).Msg("Failed to save grid state after emergency close")
		}
	}()
	if err := g.flatten(); err != nil {
		g.notify("emergency_failed", GridNotification{
			Type:   "emergency_failed",
			Pair:   g.pair,
			Reason: fmt.Sprintf("🚨 紧急平仓失败 (%s)，仓位可能仍未平，程序会每30秒重试，请人工确认: %v", reason, err),
		})
		return err
	}

	g.notify("emergency", GridNotification{
		Type:   "emergency",
		Pair:   g.pair,
		PnL:    math.Round(g.profit*100) / 100,
		Reason: fmt.Sprintf("🚨 紧急平仓: %s | 利润=%.2f | 交易=%d", reason, g.profit, g.totalTrades),
	})

	log.Warn().
		Str("reason", reason).
		Float64("total_profit", g.profit).
		Int("total_trades", g.totalTrades).
		Msg("EMERGENCY CLOSE executed")
	return nil
}

// closeAllPositions market-closes every position on the pair. It re-reads
// positions each call and only reduces, so it is safe to retry.
func (g *GridStrategy) closeAllPositions() error {
	positions, err := g.Exchange().GetPositions(g.pair)
	if err != nil {
		return fmt.Errorf("get positions: %w", err)
	}
	var firstErr error
	for _, pos := range positions {
		if pos.Size == 0 {
			continue
		}
		if err := g.closePosition(pos); err != nil {
			if firstErr == nil {
				firstErr = err
			}
			continue
		}
		log.Info().Str("side", string(pos.Side)).Float64("size", pos.Size).Msg("Position closed")
	}
	return firstErr
}

func (g *GridStrategy) closePosition(pos exchange.Position) error {
	side := exchange.Sell
	if pos.Side == exchange.Sell { // short position → close with buy
		side = exchange.Buy
	}
	_, err := g.Exchange().PlaceOrder(exchange.OrderRequest{
		Pair:       g.pair,
		Side:       side,
		Type:       exchange.OrderMarket,
		Amount:     pos.Size,
		ReduceOnly: true,
	})
	if err != nil {
		return fmt.Errorf("close %s position of %v: %w", pos.Side, pos.Size, err)
	}
	return nil
}

func (g *GridStrategy) getEquity() float64 {
	bals, err := g.Exchange().GetBalance("USDT")
	if err != nil || len(bals) == 0 {
		return g.startEquity
	}
	return bals[0].Total
}

// getEquityCached returns cached equity (refreshes every 30s to avoid API rate limits).
func (g *GridStrategy) getEquityCached() float64 {
	if time.Since(g.equityCacheAt) > 30*time.Second {
		g.equityCache = g.getEquity()
		g.equityCacheAt = time.Now()
	}
	return g.equityCache
}

// calcQuantityPerGrid calculates quantity per grid level based on available balance.
// Formula: availBal × marginPct × leverage / (gridLevels × currentPrice)
// marginPct controls how much of available balance to allocate (default 40%).
func (g *GridStrategy) calcQuantityPerGrid() float64 {
	bals, err := g.Exchange().GetBalance("USDT")
	if err != nil || len(bals) == 0 {
		log.Warn().Err(err).Msg("calcQuantityPerGrid: failed to get balance, using config value")
		return g.quantityPerGrid
	}
	availBal := bals[0].Available
	if availBal <= 0 {
		log.Warn().Float64("avail", availBal).Msg("calcQuantityPerGrid: no available balance")
		return g.quantityPerGrid
	}

	ticker, err := g.Exchange().GetTicker(g.pair)
	if err != nil {
		log.Warn().Err(err).Msg("calcQuantityPerGrid: failed to get ticker")
		return g.quantityPerGrid
	}
	price := ticker.Last
	if price <= 0 {
		return g.quantityPerGrid
	}

	// marginPct: fraction of available balance to use (default 40%)
	marginPct := 0.40
	if g.dynamicMarginPct > 0 {
		marginPct = g.dynamicMarginPct
	}

	// Total position = availBal × marginPct × leverage
	// Per grid = total / gridLevels / price
	totalNotional := availBal * marginPct * float64(g.leverage)
	qty := totalNotional / (float64(g.gridLevels) * price * g.inst.CtVal)

	// Apply safety cap: max 90% of available balance
	maxQty := (availBal * 0.90 * float64(g.leverage)) / (float64(g.gridLevels) * price * g.inst.CtVal)
	if qty > maxQty {
		qty = maxQty
	}

	qty = math.Max(g.floorQty(qty), g.inst.MinSize)

	log.Info().
		Float64("avail_bal", availBal).
		Float64("margin_pct", marginPct).
		Float64("price", price).
		Int("grid_levels", g.gridLevels).
		Int("leverage", g.leverage).
		Float64("qty_per_grid", qty).
		Msg("Dynamic position sizing calculated")

	return qty
}

func (g *GridStrategy) rebuildGrid(reason string) error {
	// Never put orders back after an emergency close, pause or shutdown.
	if !g.running() {
		log.Debug().Str("reason", reason).Msg("Rebuild skipped (not running)")
		return nil
	}
	// Direction changes and resumes must not be skipped: the live orders would
	// stay on the old side (or be missing) while the state says otherwise.
	mandatory := reason == "ai_signal_change" || reason == "program_trend_change" || reason == "direction_setting" || reason == "resume"
	if !mandatory && g.inRebuildCooldown() {
		log.Debug().Str("reason", reason).Msg("Rebuild skipped (cooldown)")
		return nil
	}
	g.lastRebuild = time.Now()

	log.Info().Str("reason", reason).Msg("Rebuilding grid")

	// ── Close opposite-direction position before switching ──
	// If switching from short→long or long→short, close existing position first
	if reason == "ai_signal_change" && g.effectiveDir != DirBoth {
		positions, err := g.Exchange().GetPositions(g.pair)
		if err == nil {
			for _, pos := range positions {
				if pos.Pair != g.pair || pos.Size == 0 {
					continue
				}
				// OKX net mode: Sell side with positive size = short position
				opposite := exchange.Sell
				label, kind := "short→long", "空单"
				if g.effectiveDir == DirShort {
					opposite = exchange.Buy
					label, kind = "long→short", "多单"
				}
				if pos.Side != opposite {
					continue
				}
				log.Warn().Float64("size", pos.Size).Str("switch", label).Msg("Closing opposite position for direction switch")
				if err := g.closePosition(pos); err != nil {
					log.Error().Err(err).Msg("Failed to close opposite position")
					continue
				}
				g.notify("position_closed", GridNotification{
					Type:   "position_closed",
					Pair:   g.pair,
					Reason: fmt.Sprintf("方向切换平仓: %s, 平掉 %.2f 张%s", label, pos.Size, kind),
				})
			}
		}
	}

	cancelled := g.cancelAllOrders()

	if g.autoRange {
		if err := g.calculateATR(); err != nil {
			log.Warn().Err(err).Msg("ATR refresh failed, using previous value")
		}
	}
	// Also needed for a static range: it moves lastBuildPrice, without which
	// auto-shift would fire again after every cooldown.
	if err := g.calculateRange(); err != nil {
		log.Warn().Err(err).Msg("Range refresh failed, using previous value")
	}

	if err := g.refreshPosition(); err != nil {
		log.Warn().Err(err).Msg("Position refresh failed, using previous value")
	}
	g.refreshStops()
	g.syncExchangeStop()

	// Recalculate quantity per grid if it depends on the price
	if g.marginUSDT > 0 {
		if err := g.applyMargin(); err != nil {
			log.Warn().Err(err).Msg("Resizing failed, keeping the previous quantity")
		}
	} else if g.dynamicSizing {
		oldQty := g.quantityPerGrid
		g.quantityPerGrid = g.calcQuantityPerGrid()
		if g.quantityPerGrid != oldQty {
			log.Info().Float64("old_qty", oldQty).Float64("new_qty", g.quantityPerGrid).Msg("Dynamic sizing updated on rebuild")
		}
	}

	g.calculateGridPrices()
	g.rebuildCount++

	g.notify("grid_rebuild", GridNotification{
		Type:      "grid_rebuild",
		Pair:      g.pair,
		Direction: string(g.effectiveDir),
		Reason:    fmt.Sprintf("网格重建: %s | 方向=%s | 区间=%s-%s", reason, g.effectiveDir, g.px(g.lowPrice), g.px(g.highPrice)),
	})

	if err := g.placeGridOrders(); err != nil {
		return err
	}

	if err := g.saveState(); err != nil {
		log.Warn().Err(err).Msg("Failed to save grid state after rebuild")
	}
	log.Info().Int("cancelled", cancelled).Int("rebuilds", g.rebuildCount).Msg("Grid rebuilt")
	return nil
}

func (g *GridStrategy) Stop() {
	g.stopOnce.Do(g.stop)
}

func (g *GridStrategy) stop() {
	g.opMu.Lock()
	defer g.opMu.Unlock()
	if g.aiPollStop != nil {
		close(g.aiPollStop)
	}
	g.cancelAllOrders()
	for i := 0; i < 3 && len(g.orphans) > 0; i++ {
		time.Sleep(emergencyRetryDelay)
		g.sweepOrphans()
	}
	if len(g.orphans) > 0 {
		log.Error().Int("orders", len(g.orphans)).Msg("Orders may still be live on the exchange, cancel them by hand")
	}
	// The exchange stop stays: it protects a position held while the bot is off
	if g.netPos != 0 && !g.stopped {
		log.Warn().Float64("net_position", g.netPos).Bool("exchange_stop", g.exStop != nil && g.exStop.price > 0).Msg("Stopping with an open position")
	}
	if err := g.saveState(); err != nil {
		log.Warn().Err(err).Msg("Failed to save grid state on stop")
	}
	g.BaseStrategy.Stop()
	log.Info().
		Float64("profit", math.Round(g.profit*100)/100).
		Int("trades", g.totalTrades).
		Int("rebuilds", g.rebuildCount).
		Bool("stopped", g.stopped).
		Msg("Grid stopped")
}

func (g *GridStrategy) Stats() map[string]interface{} {
	g.aiMu.RLock()
	hasAI := g.autoTrend && g.lastAISignal != nil && g.lastAISignal.Fresh()
	aiDir := ""
	aiConf := 0.0
	if hasAI {
		aiDir = g.lastAISignal.Direction
		aiConf = g.lastAISignal.Confidence
	}
	g.aiMu.RUnlock()

	// Fetch before locking so a slow request does not delay the risk checks.
	positions, _ := g.Exchange().GetPositions(g.pair)
	ticker, tickerErr := g.Exchange().GetTicker(g.pair)

	g.opMu.Lock()
	defer g.opMu.Unlock()

	// Performance metrics
	runtime := time.Since(g.startTime)
	var fillRate, pnlPerTrade, equityReturn float64
	if g.totalTrades > 0 {
		fillRate = float64(g.totalTrades) / runtime.Hours()
		pnlPerTrade = g.profit / float64(g.totalTrades)
	}
	equity := g.getEquityCached()
	g.gridMu.RLock()
	activeOrders := len(g.activeOrders)
	g.gridMu.RUnlock()
	if g.startEquity > 0 {
		equityReturn = (equity - g.startEquity) / g.startEquity * 100
	}

	// Inventory + last price
	inventorySize := 0.0
	inventoryPct := 0.0
	lastPrice := 0.0
	for _, p := range positions {
		signed := p.Size
		if p.Side == exchange.Sell {
			signed = -p.Size // net mode short: display signed inventory
		}
		inventorySize += signed
	}
	if tickerErr == nil {
		lastPrice = ticker.Last
		if equity > 0 {
			inventoryPct = (inventorySize * ticker.Last * g.inst.CtVal) / equity * 100
		}
	}

	return map[string]interface{}{
		"pair":            g.pair,
		"high":            g.highPrice,
		"low":             g.lowPrice,
		"stop_loss":       g.stopLossPrice,
		"levels":          len(g.gridPrices),
		"capital":         math.Round(g.capital()*100) / 100,
		"pnl":             math.Round(g.pnl()*100) / 100,
		"unrealized":      math.Round(g.unrealized()*100) / 100,
		"loss":            math.Round(g.loss()*100) / 100,
		"loss_limit":      math.Round(g.capital()*g.maxLossPct) / 100,
		"max_loss_pct":    g.maxLossPct,
		"max_position":    g.maxPosition,
		"grid_prices":     append([]float64(nil), g.gridPrices...),
		"price_decimals":  decimals(g.inst.TickSize),
		"quantity":        g.quantityPerGrid,
		"entry_price":     g.entryPrice,
		"exchange_stop":   g.exStop != nil && g.exStop.price > 0,
		"spacing_pct":     g.spacingPct,
		"direction":       string(g.direction),
		"effective_dir":   string(g.effectiveDir),
		"trend":           string(g.currentTrend),
		"atr":             g.roundPrice(g.currentATR),
		"active_orders":   activeOrders,
		"profit":          math.Round(g.profit*100) / 100,
		"trades":          g.totalTrades,
		"rebuilds":        g.rebuildCount,
		"paused":          g.paused,
		"stopped":         g.stopped,
		"runtime_hours":   math.Round(runtime.Hours()*10) / 10,
		"ai_signal":       hasAI,
		"ai_direction":    aiDir,
		"ai_confidence":   math.Round(aiConf*100) / 100,
		// Performance metrics
		"equity":          math.Round(equity*100) / 100,
		"equity_return":   math.Round(equityReturn*100) / 100,
		"fill_rate_h":     math.Round(fillRate*100) / 100, // fills per hour
		"pnl_per_trade":   math.Round(pnlPerTrade*100) / 100,
		"inventory_size":  math.Round(inventorySize*1000) / 1000,
		"inventory_pct":   math.Round(inventoryPct*10) / 10,
		"start_equity":    math.Round(g.startEquity*100) / 100,
		"last_price":      lastPrice,
	}
}

// ── Breakout Detection & Handling ──

// handleBreakout detects price breaking out of grid range and responds.
func (g *GridStrategy) handleBreakout(price float64) {
	if g.highPrice == 0 || g.lowPrice == 0 || g.currentATR == 0 {
		return
	}

	breakoutAbove := price > g.highPrice
	breakoutBelow := price < g.lowPrice

	if !breakoutAbove && !breakoutBelow {
		return
	}

	// Calculate how far price is beyond grid range
	var distancePct float64
	if breakoutAbove {
		distancePct = (price - g.highPrice) / g.highPrice * 100
	} else {
		distancePct = (g.lowPrice - price) / g.lowPrice * 100
	}

	// Only act if price is >1% beyond grid range
	if distancePct < 1.0 {
		return
	}

	if time.Since(g.lastBreakoutChk) < breakoutCheckInterval {
		return
	}
	g.lastBreakoutChk = time.Now()

	// Get current position to assess inventory imbalance
	positions, err := g.Exchange().GetPositions(g.pair)
	if err != nil {
		log.Warn().Err(err).Msg("Breakout check: positions unavailable, retrying")
		return
	}
	if len(positions) == 0 {
		// No position — just widen grid
		g.handleBreakoutWiden(price, breakoutAbove)
		return
	}

	posSize := 0.0
	for _, p := range positions {
		posSize += p.Size
	}

	// If position is small relative to equity, widen grid
	equity := g.getEquityCached()
	if equity == 0 {
		return
	}
	positionPct := (posSize * price * g.inst.CtVal) / equity

	if positionPct < 0.30 {
		// Low inventory — widen grid
		g.handleBreakoutWiden(price, breakoutAbove)
	} else if positionPct < 0.60 {
		// Medium inventory — widen + hedge partial
		g.handleBreakoutHedge(price, breakoutAbove, positions)
	} else {
		// Heavy inventory — emergency close
		direction := "上方"
		if breakoutBelow {
			direction = "下方"
		}
		g.emergencyClose(fmt.Sprintf("突破%s %.1f%%, 仓位过重 %.0f%%", direction, distancePct, positionPct*100))
	}
}

// handleBreakoutWiden rebuilds grid centered on current price with wider range.
func (g *GridStrategy) handleBreakoutWiden(price float64, above bool) {
	if g.inRebuildCooldown() {
		return
	}
	// Expand grid range by 50%
	rangeSize := g.highPrice - g.lowPrice
	expandBy := rangeSize * 0.25 // expand each side by 25%

	if above {
		g.highPrice += expandBy
		g.lowPrice += expandBy * 0.5 // slight upward shift
	} else {
		g.lowPrice -= expandBy
		g.highPrice -= expandBy * 0.5 // slight downward shift
	}

	// Rebuild grid with new bounds
	g.notify("breakout_widen", GridNotification{
		Type:   "breakout_widen",
		Pair:   g.pair,
		Price:  price,
		Reason: fmt.Sprintf("突破! 价格%s超出网格, 扩大范围至 %s-%s", g.px(price), g.px(g.lowPrice), g.px(g.highPrice)),
	})
	_ = g.rebuildGrid("breakout_widen")
}

// handleBreakoutHedge widens grid and partially hedges position.
func (g *GridStrategy) handleBreakoutHedge(price float64, above bool, positions []exchange.Position) {
	// Once per rebuild, or every check would shave another 30% off the position
	if g.inRebuildCooldown() {
		return
	}

	// First widen
	g.handleBreakoutWiden(price, above)

	// Then hedge 30% of position
	for _, pos := range positions {
		if pos.Size == 0 {
			continue
		}
		hedgeQty := g.floorQty(pos.Size * 0.3)
		if hedgeQty < g.inst.MinSize {
			continue
		}
		hedgeSide := exchange.Sell
		if pos.Side == exchange.Sell { // short position → hedge with buy
			hedgeSide = exchange.Buy
		}
		_, err := g.Exchange().PlaceOrder(exchange.OrderRequest{
			Pair:       g.pair,
			Side:       hedgeSide,
			Type:       exchange.OrderMarket,
			Amount:     hedgeQty,
			ReduceOnly: true,
		})
		if err != nil {
			log.Error().Err(err).Msg("Breakout hedge order failed")
		} else {
			g.notify("breakout_hedge", GridNotification{
				Type:   "breakout_hedge",
				Pair:   g.pair,
				Price:  price,
				Reason: fmt.Sprintf("突破对冲: %s %.4f @ %s", hedgeSide, hedgeQty, g.px(price)),
			})
		}
	}
}

// ── Dynamic Spacing ──

// adjustSpacing dynamically adjusts grid spacing based on ATR volatility.
func (g *GridStrategy) adjustSpacing() {
	if g.currentATR == 0 || g.avgATR == 0 || g.inRebuildCooldown() {
		return
	}

	// Volatility ratio: current ATR vs average ATR
	volRatio := g.currentATR / g.avgATR

	// Base spacing from config
	baseSpacing := g.baseSpacing
	newSpacing := baseSpacing

	if volRatio > 1.5 {
		// High volatility: widen spacing (less levels, bigger profit per fill)
		newSpacing = baseSpacing * (1 + (volRatio-1.5)*0.3)
		if newSpacing > baseSpacing*2.0 {
			newSpacing = baseSpacing * 2.0
		}
	} else if volRatio < 0.6 {
		// Low volatility: tighten spacing (more levels, smaller profit but more fills)
		newSpacing = baseSpacing * (0.7 + volRatio*0.3)
	}

	newSpacing = math.Round(newSpacing*100) / 100
	// Every change cancels and re-places the whole grid, so ignore small ones.
	// The 0.5% floor must not block returning to a tighter configured spacing.
	significant := math.Abs(newSpacing-g.spacingPct) >= g.spacingPct*0.1
	if significant && (newSpacing >= 0.5 || newSpacing >= baseSpacing) {
		log.Info().
			Float64("old_spacing", g.spacingPct).
			Float64("new_spacing", newSpacing).
			Float64("vol_ratio", volRatio).
			Msg("Dynamic spacing adjusted")

		g.spacingPct = newSpacing
		_ = g.rebuildGrid("dynamic_spacing")
	}
}

// ── Helpers ──

func calcATR(candles []exchange.Candle, period int) float64 {
	if len(candles) < period+1 {
		return 0
	}
	var sum float64
	for i := len(candles) - period; i < len(candles); i++ {
		prev := candles[i-1]
		curr := candles[i]
		tr := math.Max(curr.High-curr.Low, math.Max(math.Abs(curr.High-prev.Close), math.Abs(curr.Low-prev.Close)))
		sum += tr
	}
	return sum / float64(period)
}

func calcEMA(closes []float64, period int) float64 {
	if len(closes) < period {
		return closes[len(closes)-1]
	}
	k := 2.0 / float64(period+1)
	ema := 0.0
	for i := 0; i < period; i++ {
		ema += closes[i]
	}
	ema /= float64(period)
	for i := period; i < len(closes); i++ {
		ema = closes[i]*k + ema*(1-k)
	}
	return ema
}

// calcRSI computes the Relative Strength Index.
func calcRSI(closes []float64, period int) float64 {
	if len(closes) < period+1 {
		return 50
	}
	var avgGain, avgLoss float64
	for i := 1; i <= period; i++ {
		delta := closes[i] - closes[i-1]
		if delta > 0 {
			avgGain += delta
		} else {
			avgLoss -= delta
		}
	}
	avgGain /= float64(period)
	avgLoss /= float64(period)

	for i := period + 1; i < len(closes); i++ {
		delta := closes[i] - closes[i-1]
		gain, loss := 0.0, 0.0
		if delta > 0 {
			gain = delta
		} else {
			loss = -delta
		}
		avgGain = (avgGain*float64(period-1) + gain) / float64(period)
		avgLoss = (avgLoss*float64(period-1) + loss) / float64(period)
	}

	if avgLoss == 0 {
		return 100
	}
	rs := avgGain / avgLoss
	return 100 - 100/(1+rs)
}

// calcMACD returns (macdLine, signalLine, histogram).
func calcMACD(closes []float64, fast, slow, signal int) (float64, float64, float64) {
	if len(closes) < slow+signal {
		return 0, 0, 0
	}
	// Calculate full EMA series for fast and slow
	fastEMA := calcEMASeries(closes, fast)
	slowEMA := calcEMASeries(closes, slow)

	// MACD line = fast EMA - slow EMA (aligned at end)
	macdVals := make([]float64, 0, len(fastEMA))
	start := len(slowEMA) - len(fastEMA) // slowEMA is shorter
	if start < 0 {
		start = 0
	}
	minLen := len(fastEMA)
	if len(slowEMA)-start < minLen {
		minLen = len(slowEMA) - start
	}
	for i := 0; i < minLen; i++ {
		macdVals = append(macdVals, fastEMA[len(fastEMA)-minLen+i]-slowEMA[len(slowEMA)-minLen+i])
	}

	if len(macdVals) < signal {
		return 0, 0, 0
	}

	signalLine := calcEMA(macdVals, signal)
	macdLine := macdVals[len(macdVals)-1]
	hist := macdLine - signalLine

	return macdLine, signalLine, hist
}

// calcEMASeries returns the full EMA series.
func calcEMASeries(closes []float64, period int) []float64 {
	if len(closes) < period {
		return closes
	}
	result := make([]float64, len(closes))
	k := 2.0 / float64(period+1)

	// SMA seed
	var sum float64
	for i := 0; i < period; i++ {
		sum += closes[i]
	}
	result[period-1] = sum / float64(period)

	for i := period; i < len(closes); i++ {
		result[i] = closes[i]*k + result[i-1]*(1-k)
	}
	return result[period-1:]
}

// calcSuperTrend returns (direction: +1=bull/-1=bear, value).
func calcSuperTrend(highs, lows, closes []float64, period int, mult float64) (int, float64) {
	n := len(closes)
	if n < period+1 {
		return 1, closes[n-1]
	}

	// Calculate ATR series
	trs := make([]float64, n)
	atr := make([]float64, n)
	for i := 1; i < n; i++ {
		trs[i] = math.Max(highs[i]-lows[i],
			math.Max(math.Abs(highs[i]-closes[i-1]),
				math.Abs(lows[i]-closes[i-1])))
	}
	// Smooth ATR
	for i := period; i < n; i++ {
		var sum float64
		for j := i - period + 1; j <= i; j++ {
			sum += trs[j]
		}
		atr[i] = sum / float64(period)
	}

	// Calculate SuperTrend bands
	var upperBand, lowerBand float64
	var prevUpper, prevLower float64
	dir := 1

	for i := period; i < n; i++ {
		hl2 := (highs[i] + lows[i]) / 2
		rawUpper := hl2 + mult*atr[i]
		rawLower := hl2 - mult*atr[i]

		// Bands only tighten (lower rises, upper falls) until price breaks them
		if i > period && prevLower != 0 {
			if rawLower > prevLower || closes[i-1] < prevLower {
				lowerBand = rawLower
			} else {
				lowerBand = prevLower
			}
			if rawUpper < prevUpper || closes[i-1] > prevUpper {
				upperBand = rawUpper
			} else {
				upperBand = prevUpper
			}
		} else {
			upperBand = rawUpper
			lowerBand = rawLower
		}

		// Determine direction
		if i == period {
			dir = 1
		} else if prevUpper != 0 && closes[i] > prevUpper {
			dir = 1
		} else if prevLower != 0 && closes[i] < prevLower {
			dir = -1
		}
		// else keep previous dir

		prevUpper = upperBand
		prevLower = lowerBand
	}

	stVal := lowerBand
	if dir == -1 {
		stVal = upperBand
	}
	return dir, stVal
}

// sliceAvg returns the average of a float64 slice.
func sliceAvg(s []float64) float64 {
	if len(s) == 0 {
		return 0
	}
	var sum float64
	for _, v := range s {
		sum += v
	}
	return sum / float64(len(s))
}

// accountDrawdownHit is the check for spot grids, whose own profit is not
// tracked: the loss of the whole USDT balance since the start.
func (g *GridStrategy) accountDrawdownHit() bool {
	if g.startEquity <= 0 { // balance was unavailable at start
		g.startEquity = g.getEquityCached()
	}
	if g.maxDrawdownPct <= 0 || g.startEquity <= 0 {
		return false
	}
	drawdown := (g.startEquity - g.getEquityCached()) / g.startEquity
	if drawdown < g.maxDrawdownPct {
		return false
	}
	log.Warn().Float64("drawdown_pct", drawdown*100).Float64("start", g.startEquity).Msg("MAX DRAWDOWN reached!")
	return true
}

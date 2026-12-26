package grid

import (
	"errors"
	"fmt"
	"math"
	"sort"
	"time"

	"github.com/bengalm/mkk/pkg/exchange"
	"github.com/rs/zerolog/log"
)

// lossRecheck paces position requests while the loss limit looks exceeded.
const lossRecheck = 2 * time.Second

// ── Profit and loss of this grid alone ──

// unrealized is the open position's profit at the last known price.
func (g *GridStrategy) unrealized() float64 {
	if g.netPos == 0 || g.entryPrice <= 0 || g.lastPrice <= 0 {
		return 0
	}
	return (g.lastPrice - g.entryPrice) * g.netPos * g.inst.CtVal
}

// pnl is what this grid made: realized, after fees, plus unrealized. Whatever a
// position had gained or lost before the grid took it over is left out.
func (g *GridStrategy) pnl() float64 { return g.profit + g.unrealized() - g.adopted }

// loss is how far pnl is below the point the loss limit counts from.
func (g *GridStrategy) loss() float64 { return math.Max(0, g.lossBase-g.pnl()) }

// capital is the USDT put into the grid. Without margin_usdt it is estimated
// from the order size.
func (g *GridStrategy) capital() float64 {
	if g.marginUSDT > 0 || g.leverage <= 0 {
		return g.marginUSDT
	}
	return g.quantityPerGrid * g.levelCount() * g.lastBuildPrice * g.inst.CtVal / float64(g.leverage)
}

// Capital is the USDT put into the grid.
func (g *GridStrategy) Capital() float64 {
	g.opMu.Lock()
	defer g.opMu.Unlock()
	return g.capital()
}

func (g *GridStrategy) levelCount() float64 { return float64(g.gridLevels/2*2 + 1) } // both halves and the center

// startLedger sets the reference points, once position and price are known.
func (g *GridStrategy) startLedger(reset bool) {
	g.lastPrice = g.lastBuildPrice
	if !g.ledgerResumed {
		g.adopted = g.unrealized()
	}
	if !g.ledgerResumed || reset {
		g.lossBase = g.pnl()
	}
}

// lossLimitHit reports whether the grid lost more than its limit. Position and
// realized profit arrive separately, so a breach only counts when it is
// confirmed with a fresh position.
func (g *GridStrategy) lossLimitHit() bool {
	limit := g.capital() * g.maxLossPct / 100
	if limit <= 0 || g.loss() < limit || time.Since(g.lossCheckedAt) < lossRecheck {
		return false
	}
	g.lossCheckedAt = time.Now()
	if err := g.refreshPosition(); err != nil {
		log.Warn().Err(err).Msg("Loss limit looks exceeded, but the position is unknown; checking again")
		return false
	}
	return g.loss() >= limit
}

// recordUntracked books a fill of an order the grid no longer tracks: its own
// market orders, stop-losses on the exchange, partly filled cancelled orders.
func (g *GridStrategy) recordUntracked(trade exchange.Trade) {
	if trade.Pair != g.pair || !trade.Timestamp.After(g.ledgerSince) {
		return // replayed history
	}
	g.profit += trade.PnL + trade.Fee
	if !g.stopped {
		if err := g.refreshPosition(); err != nil {
			log.Warn().Err(err).Msg("Position refresh failed, will retry")
		} else if g.haltIfStopFired() {
			return // state is saved
		}
	}
	if err := g.saveState(); err != nil {
		log.Warn().Err(err).Msg("Failed to save grid state")
	}
}

// ── Exposure limit ──

// room is how many more contracts may be ordered on a side before the position
// could exceed margin × leverage. Orders that reduce the position have more.
func (g *GridStrategy) room(side exchange.OrderSide) float64 {
	if g.marginUSDT <= 0 {
		return math.Inf(1)
	}
	room := g.maxPosition - g.netPos
	if side == exchange.Sell {
		room = g.maxPosition + g.netPos
	}
	g.gridMu.RLock()
	defer g.gridMu.RUnlock()
	for _, o := range g.activeOrders {
		if o.side == side && !o.reduceOnly {
			room -= o.amount
		}
	}
	return room + 1e-9
}

// limitExposure drops opening orders beyond the room, farthest first.
func (g *GridStrategy) limitExposure(reqs []exchange.OrderRequest, last float64) []exchange.OrderRequest {
	room := map[exchange.OrderSide]float64{exchange.Buy: g.room(exchange.Buy), exchange.Sell: g.room(exchange.Sell)}
	sort.SliceStable(reqs, func(i, j int) bool { return math.Abs(reqs[i].Price-last) < math.Abs(reqs[j].Price-last) })
	out := reqs[:0]
	for _, r := range reqs {
		if !r.ReduceOnly {
			if r.Amount > room[r.Side] {
				continue
			}
			room[r.Side] -= r.Amount
		}
		out = append(out, r)
	}
	if n := len(reqs) - len(out); n > 0 {
		log.Info().Int("skipped", n).Float64("net_position", g.netPos).Float64("max_position", g.maxPosition).Msg("Orders skipped: position is at the limit for the invested amount")
	}
	return out
}

// ── Changing the amount ──

// ResizePlan says what a change of the invested amount would do.
type ResizePlan struct {
	OldMargin   float64 `json:"old_margin"`
	NewMargin   float64 `json:"new_margin"`
	OldQuantity float64 `json:"old_quantity"` // contracts per level
	NewQuantity float64 `json:"new_quantity"`
	Position    float64 `json:"position"`     // contracts, long positive
	MaxPosition float64 `json:"max_position"` // allowed by the new amount
	Excess      float64 `json:"excess"`       // contracts above that
	Loss        float64 `json:"loss"`         // counted against the limit so far, USDT
	NewLimit    float64 `json:"new_limit"`    // USDT
	LossTooHigh bool    `json:"loss_too_high"`
	Warning     string  `json:"warning,omitempty"`
}

// ResizeOptions are the user's answers to the questions a plan can raise.
type ResizeOptions struct {
	Reduce    bool // close Excess at market; otherwise it only shrinks through the grid
	ResetLoss bool // count the loss limit from now on
}

// ErrLossTooHigh means the change would trip the loss limit at once.
var ErrLossTooHigh = errors.New("当前亏损已超过新的亏损上限，修改后会立即平仓；请选择从现在重新计算亏损，或调高上限")

// PlanResize works out a change without making it.
func (g *GridStrategy) PlanResize(margin, maxLossPct float64) (ResizePlan, error) {
	g.opMu.Lock()
	defer g.opMu.Unlock()
	plan, err := g.planResize(margin, maxLossPct)
	return plan, err
}

func (g *GridStrategy) planResize(margin, maxLossPct float64) (ResizePlan, error) {
	if g.stopped || !g.IsActive() {
		return ResizePlan{}, errors.New("网格已停止，请重新启动")
	}
	if err := g.refreshPosition(); err != nil {
		return ResizePlan{}, fmt.Errorf("查询持仓失败: %w", err)
	}
	qty, maxPos, err := g.sizeFor(margin)
	if err != nil {
		return ResizePlan{}, err
	}
	p := ResizePlan{
		OldMargin: g.capital(), NewMargin: margin,
		OldQuantity: g.quantityPerGrid, NewQuantity: qty,
		Position: g.netPos, MaxPosition: maxPos,
		Loss: g.loss(), NewLimit: margin * maxLossPct / 100,
	}
	if over := math.Abs(g.netPos) - maxPos; over > 1e-9 {
		p.Excess = snap(math.Ceil(over/g.inst.LotSize-1e-9), g.inst.LotSize)
	}
	p.LossTooHigh = p.Loss >= p.NewLimit
	return p, nil
}

// Resize changes the invested amount and the loss limit of a running grid.
// Levels stay where they are: only the size of the opening orders changes.
// Close orders keep covering the position they belong to.
func (g *GridStrategy) Resize(margin, maxLossPct float64, opt ResizeOptions) (ResizePlan, error) {
	g.opMu.Lock()
	defer g.opMu.Unlock()
	plan, err := g.planResize(margin, maxLossPct)
	if err != nil {
		return plan, err // nothing changed so far
	}
	if plan.LossTooHigh && !opt.ResetLoss {
		return plan, ErrLossTooHigh
	}

	resized := plan.NewQuantity != g.quantityPerGrid
	g.marginUSDT, g.maxLossPct = margin, maxLossPct
	g.quantityPerGrid, g.maxPosition = plan.NewQuantity, plan.MaxPosition
	if opt.ResetLoss {
		g.lossBase = g.pnl()
	}

	reduce := opt.Reduce && plan.Excess > 0
	if g.running() && (resized || reduce || plan.Excess > 0) {
		reopen := g.pullOrders(reduce)
		if reduce {
			if err := g.reducePosition(plan); err != nil {
				log.Error().Err(err).Msg("Reducing the position failed")
				plan.Warning = "金额已修改，但减仓失败：" + err.Error() + "。超出的仓位会保留，只减不加；可以再次修改来重试。"
			}
			reopen = append(reopen, g.closeOrders(g.lastPrice)...)
		}
		if err := g.placeOrders(g.limitExposure(reopen, g.lastPrice)); err != nil {
			log.Error().Err(err).Msg("Placing resized orders failed")
			plan.Warning += "部分挂单没有恢复，下次重建网格时会补上。"
		}
	} else if reduce { // paused: there are no orders to replace
		if err := g.reducePosition(plan); err != nil {
			plan.Warning = "金额已修改，但减仓失败：" + err.Error()
		}
	}
	g.syncExchangeStop()
	if err := g.saveState(); err != nil {
		log.Warn().Err(err).Msg("Failed to save grid state after resize")
	}
	g.notify("grid_resize", GridNotification{
		Type:   "grid_resize",
		Pair:   g.pair,
		Reason: fmt.Sprintf("投入调整: %.2f → %.2f USDT, 每格 %v → %v 张, 亏损上限 %.2f USDT", plan.OldMargin, margin, plan.OldQuantity, plan.NewQuantity, plan.NewLimit),
	})
	return plan, nil
}

// pullOrders cancels the opening orders, and with closing also the close
// orders, and returns the opening ones in the new size. An order that cannot be
// cancelled stays tracked as it is: it may just have filled.
func (g *GridStrategy) pullOrders(closing bool) []exchange.OrderRequest {
	g.gridMu.RLock()
	pull := make(map[string]gridOrder)
	for id, o := range g.activeOrders {
		if closing || !o.reduceOnly {
			pull[id] = o
		}
	}
	g.gridMu.RUnlock()

	var reqs []exchange.OrderRequest
	for id, o := range pull {
		if err := g.Exchange().CancelOrder(g.pair, id); err != nil {
			log.Warn().Err(err).Str("id", id).Msg("Order keeps its old size: cancel failed")
			continue
		}
		g.gridMu.Lock()
		delete(g.activeOrders, id)
		if g.orders[o.price] == id {
			delete(g.orders, o.price)
		}
		g.gridMu.Unlock()
		if !o.reduceOnly {
			reqs = append(reqs, exchange.OrderRequest{
				Pair: g.pair, Side: o.side, Type: exchange.OrderLimit, Price: o.price,
				Amount: g.quantityPerGrid, ClientID: newClientID(),
			})
		}
	}
	return reqs
}

// reducePosition closes the plan's excess at market and waits for it to show.
func (g *GridStrategy) reducePosition(plan ResizePlan) error {
	side := exchange.Sell
	if plan.Position < 0 {
		side = exchange.Buy
	}
	if _, err := g.Exchange().PlaceOrder(exchange.OrderRequest{
		Pair: g.pair, Side: side, Type: exchange.OrderMarket, Amount: plan.Excess, ReduceOnly: true,
	}); err != nil {
		return err
	}
	for i := 0; i < 5; i++ {
		if err := g.refreshPosition(); err == nil && math.Abs(g.netPos) <= plan.MaxPosition+1e-9 {
			return nil
		}
		time.Sleep(emergencyRetryDelay / 4)
	}
	return nil // accepted; the fill event brings the position up to date
}

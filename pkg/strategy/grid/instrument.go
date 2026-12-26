package grid

import (
	"fmt"
	"math"
	"strconv"
	"strings"

	"github.com/bengalm/mkk/pkg/exchange"
)

// defaultInstrument is used with exchanges that do not publish trading rules,
// such as the backtester's.
var defaultInstrument = exchange.Instrument{TickSize: 0.01, LotSize: 0.1, CtVal: 1}

// ID tells several running grids apart.
func (g *GridStrategy) ID() string { return "grid:" + g.pair }

// Halted reports whether the grid ended itself or was closed by EmergencyClose,
// and whether its position is still waiting to be closed.
func (g *GridStrategy) Halted() (halted, closing bool) {
	g.opMu.Lock()
	defer g.opMu.Unlock()
	return g.stopped, g.closePending
}

func (g *GridStrategy) loadInstrument() error {
	g.inst = defaultInstrument
	src, ok := g.Exchange().(interface {
		GetInstrument(pair string) (exchange.Instrument, error)
	})
	if !ok {
		return nil
	}
	inst, err := src.GetInstrument(g.pair)
	if err != nil {
		return fmt.Errorf("trading rules of %s: %w", g.pair, err)
	}
	g.inst = inst
	return nil
}

// decimals returns how many decimal places a step such as 0.001 has.
func decimals(step float64) int {
	_, frac, _ := strings.Cut(strconv.FormatFloat(step, 'f', -1, 64), ".")
	return len(frac)
}

// snap turns n steps into the float64 closest to that decimal value, so equal
// prices compare equal and can be map keys.
func snap(n, step float64) float64 {
	v, _ := strconv.ParseFloat(strconv.FormatFloat(n*step, 'f', decimals(step), 64), 64)
	return v
}

func (g *GridStrategy) roundPrice(p float64) float64 {
	return snap(math.Round(p/g.inst.TickSize), g.inst.TickSize)
}

// floorQty rounds an amount down to a valid order size.
func (g *GridStrategy) floorQty(q float64) float64 {
	return snap(math.Floor(q/g.inst.LotSize+1e-9), g.inst.LotSize)
}

// px formats a price with the pair's precision.
func (g *GridStrategy) px(p float64) string {
	return strconv.FormatFloat(p, 'f', decimals(g.inst.TickSize), 64)
}

// sizeFor spreads margin × leverage evenly over the levels. It returns the
// contracts per level and the largest position the margin allows.
func (g *GridStrategy) sizeFor(margin float64) (qty, maxPos float64, err error) {
	ticker, err := g.Exchange().GetTicker(g.pair)
	if err != nil {
		return 0, 0, fmt.Errorf("get price for sizing: %w", err)
	}
	if ticker.Last <= 0 || g.gridLevels <= 0 || g.leverage <= 0 {
		return 0, 0, fmt.Errorf("cannot size grid: price=%v levels=%d leverage=%d", ticker.Last, g.gridLevels, g.leverage)
	}
	perContract := ticker.Last * g.inst.CtVal
	maxPos = g.floorQty(margin * float64(g.leverage) / perContract)
	qty = g.floorQty(margin * float64(g.leverage) / g.levelCount() / perContract)
	if qty < g.inst.MinSize || qty <= 0 {
		need := g.inst.MinSize * perContract * g.levelCount() / float64(g.leverage)
		return 0, 0, fmt.Errorf("投入 %.2f USDT 太少: %s 在 %d 格、%d 倍杠杆下至少需要 %.2f USDT", margin, g.pair, g.gridLevels, g.leverage, math.Ceil(need*100)/100)
	}
	return qty, maxPos, nil
}

// applyMargin sizes the grid from marginUSDT.
func (g *GridStrategy) applyMargin() error {
	qty, maxPos, err := g.sizeFor(g.marginUSDT)
	if err != nil {
		return err
	}
	g.quantityPerGrid, g.maxPosition = qty, maxPos
	return nil
}

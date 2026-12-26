package gridmgr

import (
	"github.com/bengalm/mkk/pkg/exchange"
	"github.com/bengalm/mkk/pkg/strategy/grid"
)

// runner feeds one grid from its own goroutine. All pairs share the exchange's
// connections, so a grid that is busy placing orders must not hold up the
// stop-loss checks of the others.
type runner struct {
	grid    *grid.GridStrategy
	ticks   chan exchange.Ticker // holds only the latest
	candles chan exchange.Candle
	fills   chan exchange.Trade
	quit    chan struct{}
}

func newRunner(g *grid.GridStrategy) *runner {
	return &runner{
		grid:    g,
		ticks:   make(chan exchange.Ticker, 1),
		candles: make(chan exchange.Candle, 8),
		fills:   make(chan exchange.Trade, 1024),
		quit:    make(chan struct{}),
	}
}

func (r *runner) tick(t exchange.Ticker) {
	for {
		select {
		case r.ticks <- t:
			return
		default:
		}
		select { // drop the outdated one
		case <-r.ticks:
		default:
		}
	}
}

func (r *runner) candle(c exchange.Candle) {
	select {
	case r.candles <- c:
	default: // only triggers a periodic check, the next one will do
	}
}

func (r *runner) fill(t exchange.Trade) {
	select {
	case r.fills <- t:
	case <-r.quit:
	}
}

// loop runs until quit is closed and calls onHalt when the grid ended itself.
func (r *runner) loop(onHalt func()) {
	for {
		select {
		case <-r.quit:
			return
		case t := <-r.fills:
			r.grid.OnFill(t)
		case c := <-r.candles:
			r.grid.OnCandle(c)
		case t := <-r.ticks:
			r.grid.OnTick(t)
			if halted, _ := r.grid.Halted(); halted {
				onHalt()
			}
		}
	}
}

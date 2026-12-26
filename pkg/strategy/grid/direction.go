package grid

import (
	"errors"
	"fmt"

	"github.com/rs/zerolog/log"
)

// ErrOppositePosition means the grid holds a position against the new direction.
var ErrOppositePosition = errors.New("当前持仓与新方向相反，切换前要先按市价平掉")

var directionNames = map[Direction]string{DirAuto: "自动判断", DirBoth: "双向", DirLong: "做多", DirShort: "做空"}

// SetDirection changes the direction setting of a running grid. Profit and the
// loss limit go on counting. A position against a fixed new direction is closed
// at market if closeOpposite allows it. With auto the current trend applies at
// once, which can close a position too, as any later change of the trend can.
func (g *GridStrategy) SetDirection(direction string, closeOpposite bool) error {
	g.opMu.Lock()
	defer g.opMu.Unlock()
	dir, old := Direction(direction), g.direction
	if directionNames[dir] == "" {
		return fmt.Errorf("方向无效: %q", direction)
	}
	if !g.running() {
		return errors.New("网格已停止或因波动暂停，现在不能修改方向")
	}
	if dir == old {
		return nil
	}

	if dir == DirLong || dir == DirShort {
		if err := g.refreshPosition(); err != nil {
			return fmt.Errorf("查询持仓失败: %w", err)
		}
		if dir == DirLong && g.netPos < 0 || dir == DirShort && g.netPos > 0 {
			if !closeOpposite {
				return ErrOppositePosition
			}
			g.cancelAllOrders() // or a fill could open it again
			if err := g.closeAllPositions(); err != nil {
				if e := g.rebuildGrid("direction_setting"); e != nil {
					log.Error().Err(e).Msg("Restoring the orders failed")
				}
				return fmt.Errorf("平仓失败，方向没有修改: %w", err)
			}
		}
	}

	before := g.effectiveDir
	g.direction, g.autoTrend = dir, dir == DirAuto
	g.notify("trend_change", GridNotification{
		Type: "trend_change", Pair: g.pair, Direction: string(dir),
		Reason: fmt.Sprintf("方向设置: %s → %s", directionNames[old], directionNames[dir]),
	})
	if g.autoTrend {
		g.currentTrend = map[Direction]Trend{DirLong: TrendUp, DirShort: TrendDown, DirBoth: TrendSide}[before]
		g.aiMu.Lock()
		g.lastAISignal = nil // what was read before may not have been applied
		g.aiMu.Unlock()
		err := g.loadAISignal()
		if err != nil && g.lastAISignal == nil { // no usable signal
			err = g.detectTrend()
		}
		if err != nil {
			log.Warn().Err(err).Msg("Applying the current trend failed, will be checked again")
		}
	} else {
		g.effectiveDir = dir
		g.currentTrend = map[Direction]Trend{DirLong: TrendUp, DirShort: TrendDown, DirBoth: TrendSide}[dir]
		if before != dir {
			g.refreshStops()
			if err := g.rebuildGrid("direction_setting"); err != nil {
				log.Error().Err(err).Msg("Grid rebuild after the direction change failed")
			}
		}
	}
	if err := g.saveState(); err != nil {
		log.Warn().Err(err).Msg("Failed to save grid state")
	}
	return nil
}

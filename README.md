# MKK — Crypto Trading Bot (Go + OKX)

> A high-performance cryptocurrency trading bot built with Go, featuring backtesting, paper trading, live trading, and a web dashboard.

## Features

- **3 Built-in Strategies**: Grid, DCA, RSI (extensible)
- **OKX Exchange**: Full REST + WebSocket support
- **Backtesting**: Historical candle replay with performance metrics
- **Paper Trading**: Simulated trading with realistic fills
- **Live Trading**: Real-time signal execution with risk management
- **Risk Management**: Position limits, daily loss caps, drawdown protection, R:R filtering
- **Web Dashboard**: Real-time P&L, positions, trade history
- **Event-Driven**: Pub/sub event bus for decoupled architecture
- **Data Persistence**: SQLite for trades, positions, candles, backtest results

## Quick Start

```bash
# Clone
git clone https://github.com/bengalm/mkk.git
cd mkk

# Build
go build -o mkk ./cmd/mkk

# Configure
cp config.example.yaml config.yaml
# Edit config.yaml with your OKX API keys

# List strategies
./mkk strategies

# Backtest RSI strategy
./mkk backtest rsi --pair BTC-USDT --timeframe 1h --balance 10000

# Paper trade
./mkk paper rsi --balance 10000

# Live trade (CAUTION! needs `paper: false`)
./mkk trade rsi

# Grid: trades on the exchange directly, so `paper grid` is refused.
# To try it safely set `exchange.testnet: true` with OKX demo API keys.
./mkk trade grid

# Web dashboard
./mkk serve --port 8080
```

## Architecture

```
cmd/mkk/          CLI entry point (cobra)
pkg/
  config/         YAML configuration loader
  logger/         zerolog structured logging
  eventbus/       Pub/sub event bus
  exchange/
    types.go      Exchange interface & data types
    okx/          OKX REST + WebSocket implementation
  indicator/      Technical indicators (SMA, EMA, RSI, MACD, BB, ATR, Stoch)
  strategy/
    strategy.go   Strategy interface, Registry, Manager
    grid/         Grid trading strategy
    dca/          Dollar-cost averaging strategy
    rsi/          RSI crossover strategy
  backtest/       Backtesting engine with performance metrics
  paper/          Paper trading engine (simulated)
  notifier/       Telegram notifications
  trader/         Live trading engine with risk management
  repository/     SQLite persistence layer
internal/
  web/            HTTP API + dashboard
```

## Strategy Interface

Implement the `Strategy` interface to create custom strategies:

```go
type Strategy interface {
    Name() string
    Init(config map[string]interface{}, ex Exchange, bus *EventBus) error
    OnTick(ticker Ticker)
    OnCandle(candle Candle)
    OnFill(trade Trade)
    Stop()
    IsActive() bool
}
```

Register with `init()`:
```go
func init() {
    strategy.Register("my-strategy", func() strategy.Strategy {
        return &MyStrategy{}
    })
}
```

## API Endpoints

| Endpoint | Description |
|----------|-------------|
| `GET /api/status` | Engine status & stats |
| `GET /api/positions` | Open positions |
| `GET /api/trades` | Trade history |
| `GET /api/pnl` | Daily P&L summary |
| `GET /api/balance` | Balance & equity |
| `GET /api/strategies` | Available strategies |
| `GET /api/strategy/stats` | Stats of the running strategy |
| `GET /api/candles?pair=BTC-USDT&timeframe=1h` | Candle data |
| `GET /` | Web dashboard |

## Risk Management

- **Max Position Size**: Limit USDT per trade
- **Daily Loss Limit**: Stop trading after hitting daily loss cap
- **Max Drawdown**: Auto-shutdown on excessive drawdown
- **R:R Filter**: Reject signals below minimum risk/reward ratio
- **Max Open Positions**: Limit concurrent positions

The limits above apply to signal strategies (DCA, RSI). When the drawdown limit
is hit, the engine closes all positions, including the grid's, and retries until
that succeeds.

### Grid protection

| What | Behaviour |
|------|-----------|
| Price stop-loss | Follows the net position in every direction mode: below the range for a long, above it for a short. While a position is open it only tightens (`stop_anchor`). |
| Stop-loss on OKX | The same level is kept on the exchange as a market order that closes the whole position, so it works while the bot is down (`exchange_stop`). If it cannot be placed you are notified and it is retried every 30 s. |
| Drawdown / run time | `max_drawdown_pct`, `max_runtime_hours`: cancel all orders and close the position. Run time counts from each start. |
| Failed cancel or close | Retried every 30 s. |
| Restart | Profit, trade count, drawdown baseline and stop levels are resumed from `grid_state.json` next to the binary. Not resumed after an emergency close or when older than 7 days. Orders left by a crash are cancelled; orders you placed by hand are kept. |

A normal shutdown cancels the grid's orders but **keeps the position**, protected
by the stop-loss on OKX. When upgrading from a version without this section, stop
the old bot normally: its orders carry no marker and cannot be cleaned up later.

## Configuration

See [config.example.yaml](config.example.yaml) for full configuration options.

## License

MIT

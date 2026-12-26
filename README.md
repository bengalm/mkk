# MKK — Crypto Trading Bot (Go + OKX)

> A high-performance cryptocurrency trading bot built with Go, featuring backtesting, paper trading, live trading, and a web dashboard.

## Features

- **3 Built-in Strategies**: Grid, DCA, RSI (extensible)
- **OKX Exchange**: Full REST + WebSocket support
- **Backtesting**: Historical candle replay with performance metrics
- **Paper Trading**: Simulated trading with realistic fills
- **Live Trading**: Real-time signal execution with risk management
- **Risk Management**: Position limits, daily loss caps, drawdown protection, R:R filtering
- **Pair Screening**: Scores the ten largest coins for grids and suggests parameters
- **Multi-Pair Grids**: Run grids on several pairs at once, started and stopped on the dashboard
- **Web Dashboard**: Grid controls, candles with grid levels, equity curve, daily P&L, recent fills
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
  ai/             Asks a language model for the trend
  screen/         Scores pairs and suggests grid parameters
  datahub/        Client for the datahub server
  gridmgr/        Runs several grids and backs the dashboard controls
  notifier/       Telegram notifications
  trader/         Live trading engine with risk management
  repository/     SQLite persistence layer
internal/
  web/            HTTP API; embeds the built dashboard (dist/)
web/              Dashboard source (React, Tailwind CSS, Recharts)
```

### Changing the dashboard

The built files in `internal/web/dist` are committed, so `go build` needs no
Node. After a change in `web/`, rebuild them and then the binary:

```bash
cd web
npm ci
npm run dev     # development server; forwards /api to 127.0.0.1:8080
npm run build   # writes internal/web/dist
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
| `GET /api/pnl` | Daily realized P&L and fees, by local day |
| `GET /api/balance` | Balance & equity |
| `GET /api/strategies` | Available strategies |
| `GET /api/strategy/stats` | Stats of the running strategy (the first grid) |
| `GET /api/grids` | All grids with their stats |
| `GET /api/grids/candles?pair=BTC-USDT-SWAP&timeframe=15m` | Recent candles of a grid's pair (5m, 15m, 1H, 4H, 1D) |
| `GET /api/equity?hours=24` | Account equity history |
| `GET /api/grids/candidates` | Pairs that can be started |
| `GET /api/ai` | AI trend: interval, last answers, errors |
| `POST /api/ai/interval` | Change the interval, `{"minutes": 60}`, 0 = off (needs `server.token`) |
| `POST /api/ai/run` | Ask now (needs `server.token`) |
| `GET /api/screen` | Last scoring of the candidates |
| `POST /api/screen` | Score them now (needs `server.token`) |
| `POST /api/grids/recommend` | Suggested parameters, `{"pair": "SOL-USDT-SWAP", "ai": false}` (needs `server.token`) |
| `POST /api/grids/start` | Start a grid (needs `server.token`) |
| `POST /api/grids/update` | Preview or change amount and loss limit (needs `server.token`) |
| `POST /api/grids/direction` | Change the direction of a running grid, `{"pair": "SOL-USDT-SWAP", "direction": "auto", "close_opposite": false}`; 409 if an opposite position must be closed first (needs `server.token`) |
| `POST /api/grids/stop` | Stop a grid (needs `server.token`) |
| `GET /api/candles?pair=BTC-USDT&timeframe=1h` | Candle data |
| `GET /` | Web dashboard |

## Risk Management

- **Max Position Size**: Limit USDT per trade
- **Daily Loss Limit**: Stop trading after hitting daily loss cap
- **Max Drawdown**: Auto-shutdown on excessive drawdown
- **R:R Filter**: Reject signals below minimum risk/reward ratio
- **Max Open Positions**: Limit concurrent positions

The limits above apply to signal strategies (DCA, RSI). Grids have their own
[loss limits](#several-grids-at-once), and share the daily one. When the drawdown limit
is hit, the engine closes all positions, including the grid's, and retries until
that succeeds.

### Several grids at once

`./mkk trade grid` starts the grid from `config.yaml` and serves the dashboard,
where more grids can be started and stopped while it runs.

1. Set `server.token` in `config.yaml` (at least 16 characters, for example from
   `openssl rand -hex 24`) and restart. Without it the dashboard is read-only.
   With it, every API call needs `Authorization: Bearer <token>`.
2. Open the dashboard, enter the token, choose a pair, direction, margin (USDT),
   leverage, number of levels and spacing.

- **Pairs**: the ten largest coins by market cap (CoinGecko, refreshed hourly)
  that trade as USDT perpetual on OKX, without stablecoins. A built-in list is
  used while the ranking is unavailable.
- **Size**: margin × leverage is spread evenly over the levels, using the
  contract size of the pair. All grids together may use at most 90% of equity.
  Without `margin_usdt`, the amount of the `config.yaml` grid is estimated from
  `quantity_per_grid`.
- **Stopping**: either close the position at market, or keep it with only the
  stop-loss on OKX. Stopping the `config.yaml` pair here also keeps it off after
  a restart; start it again on the dashboard.
- **Restart**: running grids resume (`grids.json`, next to the binary). A
  dashboard grid that was stopped out stays off until you start it again.
- **Loss limit**: each grid has its own, as a percentage of the amount put into it.
  It counts realized profit after fees plus unrealized profit of that pair, from
  the moment the grid was started, and closes only that grid. Funding fees are not
  included. `risk.max_drawdown_pct` still watches the whole account and closes
  **all** grids; raise it if it should only be a last resort.
- **Daily loss limit**: `risk.max_daily_loss` (USDT, default 30, 0 = off for grids)
  adds up what all grids realized today, after trading fees, by the server's local
  date. Unrealized losses and funding fees are not included. When it is reached,
  **all** grids are closed at market and none can be started until the next day,
  also after a restart (`grid_daily.json`). They do not start again by themselves.
  Trades you make by hand on a pair that has a grid count too.
- **Amount**: for grids with an amount in USDT, the position is kept within
  margin × leverage. At that limit only orders that reduce it are placed.

#### Changing the amount of a running grid

"改金额" shows the effect first and changes nothing until you confirm. Prices of
the orders stay, only their size changes. Apart from the direction (below), other
settings need a stop and a new start.

| Case | What happens |
|------|--------------|
| More | Checked against the available balance and the 90% limit, then orders are re-placed larger. |
| Less, position fits | Orders are re-placed smaller, the position is not touched. |
| Less, position too large | You choose: keep it and only place orders that reduce it, or close the excess at market now. |
| Loss already above the new limit | Refused, unless you choose to count the loss from now on. |
| Too small for the pair's minimum order | Refused, with the amount needed. |
| An order cannot be cancelled | It keeps its old size, so no level is ordered twice. |

Changing the grid from `config.yaml` this way moves it to `grids.json`: later edits
to its section in `config.yaml` no longer apply to that pair until you remove its
entry from `grids.json`.

#### Changing the direction of a running grid

"改方向" switches between automatic, two-way, long and short. The grid keeps running,
and its profit and loss limit go on counting; orders are re-placed if the effective
direction changes. If the position is against a fixed long or short, you are asked
first, because it has to be closed at market. With "自动判断" the current trend applies
at once, and an AI switch between long and short closes an opposite position without
asking. A grid paused by volatility cannot be changed until it resumes. This too moves
the grid from `config.yaml` to `grids.json`.

#### More

- **AI trend**: see [AI trend](#ai-trend).
- **AI signal files** (without `ai.api_key`): `ai_signal.json` applies to the `config.yaml` pair only. Others
  read `ai_signal_<PAIR>.json` next to the binary if it exists, and otherwise use
  the built-in trend detection.

- **Equity curve**: `trade grid` records the account equity every minute, so the
  curve starts when this version first runs. Deposits and withdrawals show in it
  too. Demo and live accounts are kept apart.

> The dashboard speaks plain HTTP. Do not expose it to the internet: set
> `server.host: "127.0.0.1"` and use an SSH tunnel
> (`ssh -L 8080:127.0.0.1:8080 your-server`), or put HTTPS in front of it.

### Choosing pairs and parameters

"选币评分" on the dashboard scores the ten candidates when you press the button; it
never runs or trades by itself. "收起" folds the panel; the browser remembers it. Points out of 100:

| Points | What | Better |
|---|---|---|
| 40 | Move of the last 3 and 7 days against a random walk | No one-way move |
| 25 | Times per day the price crossed a level and came back, last 7 days | More |
| 15 | Average daily range | 2.5% to 7% |
| 10 | Funding rate | Near 0 |
| 10 | Spread and 24-hour volume | Tight and busy |

70 and more is "适合", 50 and more "一般". A clear one-way market gets 45 at most.
The score describes recent prices and does not predict: a high score can still lose.

**datahub** (optional): with a [datahub](https://github.com/bengalm/datahub) server
the score also uses estimated liquidation zones (minus 10 if they pile up on one side
within the grid's reach), the long/short ratio and jumps in open interest (minus 5
each). Without it, or while it is down, OKX data alone is used.

```yaml
datahub:
  url: "http://127.0.0.1:8070"
  token: "..."   # content of /root/datahub/state/api_token
```

The token travels unencrypted over plain HTTP: run both on one server or use a tunnel.

**Recommended parameters**: a row's "用此参数新建", or "按行情推荐" in the new grid
form, fills in direction, spacing, levels, leverage and loss limit. You choose the
amount and confirm.

- Direction: always "自动判断" (`auto`). It follows the trend and runs both ways when
  there is none. Choose a fixed direction yourself if you want no switching.
- Spacing: about one hour's movement, 0.3% to 3%. Levels: as many as fit the grid's
  range. Leverage: at most 3, less if a stop-out would cost over 12% of the margin.
- "AI 推荐" (needs the `ai` section) lets the model adjust them. Its spacing and
  levels are kept within half and double the calculated ones, its leverage at or
  below them. Without datahub it sees prices, volume and funding only.

### AI trend

A language model can judge the trend of every grid with direction `auto`. Add this
to `config.yaml` and restart:

```yaml
ai:
  base_url: "https://open.bigmodel.cn/api/coding/paas/v4"
  api_key: "YOUR_KEY"       # empty = off
  model: "glm-5.4"
  reasoning_effort: "high"  # low, high, max; "" = the provider's default
  interval_minutes: 60      # 15 to 720
```

| Zhipu endpoint | Key | Terms |
|---|---|---|
| `https://open.bigmodel.cn/api/coding/paas/v4` | GLM Coding Plan | For the coding tools Zhipu lists only. Its FAQ sends bots and self-built apps to the standard API; breaking the terms can get the account limited, frozen or banned |
| `https://open.bigmodel.cn/api/paas/v4` | Standard API | Billed per use, allowed for your own programs |

The two keys are not interchangeable. Any other service with the OpenAI chat
completions protocol works too.

- **Dashboard**: the "AI 趋势" panel shows direction, confidence, reason, next
  request and errors per pair. It changes the interval (15 minutes to 12 hours, or
  off) and can ask at once. The chosen interval is kept in `grids.json` and then
  wins over `interval_minutes`.
- **Data sent**: public daily, 4-hour and 1-hour candles with EMA, RSI and ATR, and
  the previous answer. No balance, position or orders.
- **Effect**: `long` or `short` with a confidence of at least 0.6 sets the direction;
  anything else means a two-way grid. A change between long and short closes the
  opposite position at market, so short intervals can cost more.
- **Failures**: retried after 5 minutes while the grid keeps running. A signal is
  valid for two intervals plus 10 minutes; after that the built-in trend detection
  decides. Answers that are not valid are discarded.
  After three failures in a row you get one Telegram message (if configured), and
  another when it works again.
- **Restart**: the last signal is kept in `ai_signal_direct_<PAIR>.json` and reused
  while it is valid. With a key set, the older `ai_signal.json` files are not read.

### Grid protection

| What | Behaviour |
|------|-----------|
| Price stop-loss | Follows the net position in every direction mode: below the range for a long, above it for a short. While a position is open it only tightens (`stop_anchor`). |
| Stop-loss on OKX | The same level is kept on the exchange as a market order that closes the whole position, so it works while the bot is down (`exchange_stop`). If it cannot be placed you are notified and it is retried every 30 s. |
| Loss limit / run time | `max_loss_pct`, `max_runtime_hours`: cancel all orders and close the position. Run time counts from each start. |
| Failed cancel or close | Retried every 30 s. |
| Precision | Prices and sizes follow the tick and lot size OKX publishes for the pair. |
| Restart | Profit, trade count, loss count and stop levels are resumed from `grid_state.json` (`grid_state_<PAIR>.json` for other pairs) next to the binary. Not resumed after an emergency close or when older than 7 days. Orders left by a crash are cancelled; orders you placed by hand are kept. |

A normal shutdown cancels the grid's orders but **keeps the position**, protected
by the stop-loss on OKX. When upgrading from a version without this section, stop
the old bot normally: its orders carry no marker and cannot be cleaned up later.

## Configuration

See [config.example.yaml](config.example.yaml) for full configuration options.

## License

MIT

package main

import (
	"fmt"
	"html"
	"os"
	"os/signal"
	"path/filepath"
	"syscall"
	"time"

	_ "github.com/bengalm/mkk/pkg/strategy/dca"
	grid "github.com/bengalm/mkk/pkg/strategy/grid"
	_ "github.com/bengalm/mkk/pkg/strategy/rsi"

	"github.com/bengalm/mkk/internal/web"
	"github.com/bengalm/mkk/pkg/ai"
	"github.com/bengalm/mkk/pkg/backtest"
	"github.com/bengalm/mkk/pkg/config"
	"github.com/bengalm/mkk/pkg/datahub"
	"github.com/bengalm/mkk/pkg/eventbus"
	"github.com/bengalm/mkk/pkg/exchange"
	"github.com/bengalm/mkk/pkg/exchange/okx"
	"github.com/bengalm/mkk/pkg/gridmgr"
	"github.com/bengalm/mkk/pkg/logger"
	"github.com/bengalm/mkk/pkg/notifier"
	"github.com/bengalm/mkk/pkg/paper"
	"github.com/bengalm/mkk/pkg/repository"
	"github.com/bengalm/mkk/pkg/strategy"
	"github.com/bengalm/mkk/pkg/trader"
	"github.com/rs/zerolog/log"
	"github.com/spf13/cobra"
)

var (
	cfgFile   string
	logLevel  string
	logFormat string
)

func main() {
	rootCmd := &cobra.Command{
		Use:   "mkk",
		Short: "MKK — Crypto Trading Bot (Go + OKX)",
		Long:  "A high-performance cryptocurrency trading bot with backtesting, paper trading, and live trading support.",
	}

	rootCmd.PersistentFlags().StringVarP(&cfgFile, "config", "c", "config.yaml", "config file path")
	rootCmd.PersistentFlags().StringVarP(&logLevel, "log-level", "l", "info", "log level (debug/info/warn/error)")
	rootCmd.PersistentFlags().StringVarP(&logFormat, "log-format", "f", "console", "log format (console/json)")

	// Sub-commands
	rootCmd.AddCommand(backtestCmd())
	rootCmd.AddCommand(paperCmd())
	rootCmd.AddCommand(tradeCmd())
	rootCmd.AddCommand(serveCmd())
	rootCmd.AddCommand(strategiesCmd())
	rootCmd.AddCommand(versionCmd())

	if err := rootCmd.Execute(); err != nil {
		os.Exit(1)
	}
}

// backtestCmd runs backtesting.
func backtestCmd() *cobra.Command {
	var pair, timeframe string
	var balance float64

	cmd := &cobra.Command{
		Use:   "backtest <strategy>",
		Short: "Run backtest for a strategy",
		Args:  cobra.ExactArgs(1),
		Run: func(cmd *cobra.Command, args []string) {
			logger.Init(logLevel, logFormat)

			strategyName := args[0]
			s, err := strategy.Get(strategyName)
			if err != nil {
				log.Fatal().Err(err).Msg("Strategy not found")
			}

			cfg, err := config.Load(cfgFile)
			if err != nil {
				log.Fatal().Err(err).Msg("Load config")
			}

			ex := createExchange(cfg)
			candles, err := ex.GetCandles(exchange.CandleRequest{
				Pair:      pair,
				Timeframe: timeframe,
				Limit:     1000,
			})
			if err != nil {
				log.Fatal().Err(err).Msg("Fetch candles")
			}

			log.Info().
				Str("strategy", strategyName).
				Str("pair", pair).
				Int("candles", len(candles)).
				Msg("Starting backtest")

			engine := backtest.NewEngine(balance)
			result := engine.Run(candles, s)
			if result == nil {
				log.Fatal().Msg("Backtest produced no results")
			}

			backtest.PrintResult(result)
		},
	}

	cmd.Flags().StringVarP(&pair, "pair", "p", "BTC-USDT", "trading pair")
	cmd.Flags().StringVarP(&timeframe, "timeframe", "t", "1h", "candle timeframe")
	cmd.Flags().Float64VarP(&balance, "balance", "b", 10000, "initial balance")

	return cmd
}

// paperCmd runs paper trading with full integration.
func paperCmd() *cobra.Command {
	var balance float64

	cmd := &cobra.Command{
		Use:   "paper <strategy>",
		Short: "Run paper trading",
		Args:  cobra.ExactArgs(1),
		Run: func(cmd *cobra.Command, args []string) {
			logger.Init(logLevel, logFormat)

			strategyName := args[0]
			if strategyName == "grid" {
				// The grid places orders on the exchange itself instead of
				// emitting signals, so here it would trade for real.
				log.Fatal().Msg("grid cannot run in paper mode: it would place REAL orders. Set exchange.testnet: true with demo API keys and use 'mkk trade grid'.")
			}
			s, err := strategy.Get(strategyName)
			if err != nil {
				log.Fatal().Err(err).Msg("Strategy not found")
			}

			cfg, err := config.Load(cfgFile)
			if err != nil {
				log.Fatal().Err(err).Msg("Load config")
			}

			ex := createExchange(cfg)
			defer ex.Close()
			bus := eventbus.New()
			defer bus.Close()

			// Repository
			repo := createRepository(cfg)
			defer repo.Close()

			// Notifier (optional)
			var n *notifier.TelegramNotifier
			if cfg.Notifier.Enabled() {
				n = notifier.New(cfg.Notifier.BotToken, cfg.Notifier.ChatID)
				log.Info().Msg("Telegram notifier enabled")
			}

			paperEngine := paper.NewPaperEngine(balance, 0.002, 0.001)
			stratConfig := strategyConfig(cfg, strategyName)

			// Subscribe to strategy signals
			pair := strategy.GetStringParam(stratConfig, "pair", "BTC-USDT")
			timeframe := strategy.GetStringParam(stratConfig, "timeframe", "1h")

			bus.Subscribe(eventbus.TopicStrategy, func(e eventbus.Event) {
				sig, ok := e.Payload.(strategy.TradeSignal)
				if !ok {
					return
				}
				switch sig.Action {
				case strategy.ActionBuy:
					if _, err := paperEngine.OpenPosition(sig.Pair, exchange.Buy, sig.Amount, sig.Price, sig.StopLoss, sig.TakeProfit); err != nil {
						log.Warn().Err(err).Msg("Paper: open rejected")
						return
					}
					if n != nil {
						n.NotifyTrade(sig.Pair, "buy", sig.Price, sig.Amount)
					}
				case strategy.ActionSell:
					if _, err := paperEngine.OpenPosition(sig.Pair, exchange.Sell, sig.Amount, sig.Price, sig.StopLoss, sig.TakeProfit); err != nil {
						log.Warn().Err(err).Msg("Paper: open rejected")
						return
					}
					if n != nil {
						n.NotifyTrade(sig.Pair, "sell", sig.Price, sig.Amount)
					}
				case strategy.ActionCloseLong, strategy.ActionCloseShort:
					closed, err := paperEngine.ClosePosition(sig.Pair, sig.Price)
					if err != nil {
						log.Warn().Err(err).Msg("Paper: close rejected")
						return
					}
					if n != nil {
						n.NotifyPnL(sig.Pair, closed.PnL)
					}
				}
			})

			// Init after subscribing: strategies may emit signals from Init
			if err := s.Init(stratConfig, ex, bus); err != nil {
				log.Fatal().Err(err).Msg("Init strategy")
			}

			log.Info().
				Str("strategy", strategyName).
				Float64("balance", balance).
				Msg("Paper trading started")

			if err := ex.SubscribeCandles(pair, timeframe, s.OnCandle); err != nil {
				log.Fatal().Err(err).Msg("Subscribe candles")
			}
			// Candles arrive once per bar; stop-loss and take-profit need ticks
			if err := ex.SubscribeTicker(pair, func(t exchange.Ticker) {
				paperEngine.UpdateTicker(t)
				s.OnTick(t)
			}); err != nil {
				log.Fatal().Err(err).Msg("Subscribe ticker")
			}

			// Start web dashboard in background
			startWebServer(cfg, repo, nil, paperEngine, nil, nil)

			// Wait for shutdown
			waitForShutdown()

			summary := paperEngine.Summary()
			fmt.Printf("\nPaper Trading Summary: %+v\n", summary)
		},
	}

	cmd.Flags().Float64VarP(&balance, "balance", "b", 10000, "initial balance")
	return cmd
}

// tradeCmd runs live trading with full integration.
func tradeCmd() *cobra.Command {
	cmd := &cobra.Command{
		Use:   "trade <strategy>",
		Short: "Run live trading (USE WITH CAUTION)",
		Args:  cobra.ExactArgs(1),
		Run: func(cmd *cobra.Command, args []string) {
			logger.Init(logLevel, logFormat)

			strategyName := args[0]
			s, err := strategy.Get(strategyName)
			if err != nil {
				log.Fatal().Err(err).Msg("Strategy not found")
			}

			cfg, err := config.Load(cfgFile)
			if err != nil {
				log.Fatal().Err(err).Msg("Load config")
			}

			if cfg.Paper {
				log.Fatal().Msg("Paper mode is enabled in config. Use 'mkk paper' instead.")
			}

			ex := createExchange(cfg)
			defer ex.Close()
			bus := eventbus.New()
			defer bus.Close()

			// Repository
			repo := createRepository(cfg)
			defer repo.Close()

			// Notifier
			var n trader.Notifier
			var tn *notifier.TelegramNotifier
			if cfg.Notifier.Enabled() {
				tn = notifier.New(cfg.Notifier.BotToken, cfg.Notifier.ChatID)
				n = tn
				log.Info().Msg("Telegram notifier enabled")
			}

			// Build risk config from yaml
			risk := trader.RiskConfig{
				MaxPositionSize:  cfg.Risk.MaxPositionUSDT,
				MaxDailyLoss:     cfg.Risk.MaxDailyLoss,
				MaxDrawdownPct:   cfg.Risk.MaxDrawdownPct,
				MaxOpenPositions: cfg.Risk.MaxOpenPositions,
				DefaultLeverage:  cfg.Risk.DefaultLeverage,
				MinRiskReward:    cfg.Risk.MinRiskReward,
			}

			engine := trader.NewEngine(ex, bus, risk, repo, n)

			stratConfig := strategyConfig(cfg, strategyName)
			isGrid := strategyName == "grid" // runs on several pairs, see gridmgr
			if !isGrid {
				if err := engine.AddStrategy(s, stratConfig); err != nil {
					log.Fatal().Err(err).Msg("Add strategy")
				}
			}

			// Subscribe to strategy signals for notifications
			bus.Subscribe(eventbus.TopicStrategy, func(e eventbus.Event) {
				notif, ok := e.Payload.(grid.GridNotification)
				if !ok {
					return
				}
				if tn != nil {
					emoji := "📊"
					switch notif.Type {
					case "fill_open":
						emoji = "🟢"
					case "fill_close":
						emoji = "🔴"
					case "stop_loss", "emergency", "emergency_failed":
						emoji = "🚨"
					case "trend_change":
						emoji = "🔄"
					case "grid_rebuild", "grid_resize":
						emoji = "🔧"
					case "volatility_pause":
						emoji = "⏸️"
					case "volatility_resume":
						emoji = "▶️"
					}
					msg := fmt.Sprintf("%s [%s] %s", emoji, notif.Pair, notif.Reason)
					if err := tn.Send(msg); err != nil {
						log.Error().Err(err).Msg("Failed to send grid notification")
					}
				}
			})

			if err := engine.Start(); err != nil {
				log.Fatal().Err(err).Msg("Start engine")
			}

			log.Info().Str("strategy", strategyName).Msg("Live trading started")

			saveTrade := func(trade exchange.Trade) {
				if err := repo.SaveTrade(&trade, trade.PnL, trade.Fee, "grid_fill", strategyName); err != nil {
					log.Error().Err(err).Str("order_id", trade.ID).Msg("Failed to save trade to DB")
				}
			}

			if isGrid {
				opt := gridmgr.Options{
					Exchange:  ex,
					Engine:    engine,
					Config:    stratConfig,
					Dir:       stateDir(),
					Testnet:   cfg.Exchange.Testnet,
					OnFill:    saveTrade,
					AIMinutes: cfg.AI.IntervalMinutes,

					MaxDailyLoss: cfg.Risk.MaxDailyLoss,
				}
				if tn != nil {
					opt.Notify = func(text string) {
						if err := tn.Send(html.EscapeString(text)); err != nil {
							log.Error().Err(err).Msg("Failed to send notification")
						}
					}
				}
				if cfg.AI.Enabled() {
					opt.Analyst = ai.New(ai.Config{
						BaseURL: cfg.AI.BaseURL, APIKey: cfg.AI.APIKey,
						Model: cfg.AI.Model, ReasoningEffort: cfg.AI.ReasoningEffort,
					})
				}
				if cfg.Datahub.URL != "" {
					opt.Hub = datahub.New(cfg.Datahub.URL, cfg.Datahub.Token)
				}
				grids := gridmgr.New(opt)
				quit := make(chan struct{})
				go recordEquity(ex, repo, cfg.Exchange.Testnet, quit)
				startWebServer(cfg, repo, engine, nil, nil, grids)
				if tn != nil {
					tn.Send("🚀 <b>MKK Trading Bot Started</b>\nStrategy: grid")
				}
				if err := grids.Run(quit); err != nil {
					log.Fatal().Err(err).Msg("Start grids")
				}
				waitForShutdown()
				close(quit)
				engine.Stop()
				return
			}

			// Subscribe to market data
			pair := strategy.GetStringParam(stratConfig, "pair", "BTC-USDT")
			timeframe := strategy.GetStringParam(stratConfig, "timeframe", "1h")

			if err := ex.SubscribeCandles(pair, timeframe, s.OnCandle); err != nil {
				log.Error().Err(err).Msg("Subscribe candles failed: trend and volatility checks are OFF")
			}
			if err := ex.SubscribeTicker(pair, s.OnTick); err != nil {
				log.Error().Err(err).Msg("Subscribe ticker failed: stop-loss checks are OFF")
			}

			// Subscribe to order fills via private WS
			if err := ex.SubscribeOrders(func(trade exchange.Trade) {
				s.OnFill(trade)
				saveTrade(trade)
			}); err != nil {
				log.Error().Err(err).Msg("Failed to subscribe to order updates (non-fatal)")
			}

			// Start web dashboard in background
			startWebServer(cfg, repo, engine, nil, s, nil)

			// Send startup notification
			if cfg.Notifier.Enabled() {
				tn := notifier.New(cfg.Notifier.BotToken, cfg.Notifier.ChatID)
				tn.Send(fmt.Sprintf("🚀 <b>MKK Trading Bot Started</b>\nStrategy: %s\nPair: %s", strategyName, pair))
			}

			waitForShutdown()
			engine.Stop()
		},
	}

	return cmd
}

// serveCmd starts the web API server with dashboard.
func serveCmd() *cobra.Command {
	var port int

	cmd := &cobra.Command{
		Use:   "serve",
		Short: "Start web API server",
		Run: func(cmd *cobra.Command, args []string) {
			logger.Init(logLevel, logFormat)

			cfg, err := config.Load(cfgFile)
			if err != nil {
				log.Fatal().Err(err).Msg("Load config")
			}

			repo, err := repository.New(cfg.Database.Path)
			if err != nil {
				log.Fatal().Err(err).Msg("Init repository")
			}
			defer repo.Close()

			srv := web.NewServer(cfg.Server.Host, port, cfg.Server.Token, repo)
			log.Info().Int("port", port).Msg("Starting web server")
			if err := srv.Start(); err != nil {
				log.Fatal().Err(err).Msg("Web server failed")
			}
		},
	}

	cmd.Flags().IntVarP(&port, "port", "p", 8080, "server port")
	return cmd
}

// strategiesCmd lists available strategies.
func strategiesCmd() *cobra.Command {
	return &cobra.Command{
		Use:   "strategies",
		Short: "List available strategies",
		Run: func(cmd *cobra.Command, args []string) {
			logger.Init(logLevel, logFormat)
			names := strategy.List()
			fmt.Println("Available strategies:")
			for _, name := range names {
				fmt.Printf("  • %s\n", name)
			}
			if len(names) == 0 {
				fmt.Println("  (none registered)")
			}
		},
	}
}

// versionCmd prints version info.
func versionCmd() *cobra.Command {
	return &cobra.Command{
		Use:   "version",
		Short: "Print version",
		Run: func(cmd *cobra.Command, args []string) {
			fmt.Println("mkk v0.2.0 — Crypto Trading Bot (Go + OKX)")
		},
	}
}

// --- Helper functions ---

func createExchange(cfg *config.Config) *okx.OKXExchange {
	ex, err := okx.New(okx.Config{
		APIKey:     cfg.Exchange.APIKey,
		SecretKey:  cfg.Exchange.SecretKey,
		Passphrase: cfg.Exchange.Passphrase,
		Testnet:    cfg.Exchange.Testnet,
	})
	if err != nil {
		log.Fatal().Err(err).Msg("Failed to create exchange client")
	}
	return ex
}

func createRepository(cfg *config.Config) *repository.Repository {
	repo, err := repository.New(cfg.Database.Path)
	if err != nil {
		log.Fatal().Err(err).Msg("Failed to initialize repository")
	}
	return repo
}

func startWebServer(cfg *config.Config, repo *repository.Repository, t *trader.Engine, p *paper.PaperEngine, s strategy.Strategy, g *gridmgr.Manager) {
	port := cfg.Server.Port
	srv := web.NewServer(cfg.Server.Host, port, cfg.Server.Token, repo)
	if g != nil {
		srv.SetGrids(g)
	}
	if t != nil {
		srv.SetTrader(t)
	}
	if p != nil {
		srv.SetPaper(p)
	}
	if s != nil {
		srv.SetStrategy(s)
	}
	go func() {
		if err := srv.Start(); err != nil {
			log.Error().Err(err).Msg("Web server stopped")
		}
	}()
	log.Info().Int("port", port).Msg("Web dashboard started")
}

func strategyConfig(cfg *config.Config, name string) map[string]interface{} {
	if cfg.Strategy.Params != nil {
		if params, ok := cfg.Strategy.Params[name]; ok {
			if m, ok := params.(map[string]interface{}); ok {
				return m
			}
		}
	}
	return make(map[string]interface{})
}

// recordEquity stores the account equity every minute for the dashboard's curve.
func recordEquity(ex exchange.Exchange, repo *repository.Repository, testnet bool, quit <-chan struct{}) {
	account := "live"
	if testnet {
		account = "demo"
	}
	ticker := time.NewTicker(time.Minute)
	defer ticker.Stop()
	for {
		balances, err := ex.GetBalance("USDT")
		if err != nil {
			log.Warn().Err(err).Msg("Equity not recorded")
		}
		for _, b := range balances {
			if err := repo.SaveEquity(account, time.Now(), b.Total); err != nil {
				log.Warn().Err(err).Msg("Equity not recorded")
			}
		}
		select {
		case <-ticker.C:
		case <-quit:
			return
		}
	}
}

// stateDir is where grid state is kept: next to the binary.
func stateDir() string {
	exe, err := os.Executable()
	if err != nil {
		return "."
	}
	return filepath.Dir(exe)
}

func waitForShutdown() {
	sigChan := make(chan os.Signal, 1)
	signal.Notify(sigChan, syscall.SIGINT, syscall.SIGTERM)
	<-sigChan
	log.Info().Msg("Shutdown signal received")
}

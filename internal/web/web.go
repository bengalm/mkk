package web

import (
	"crypto/sha256"
	"crypto/subtle"
	"embed"
	"encoding/json"
	"errors"
	"io/fs"
	"net"
	"net/http"
	"strconv"
	"strings"
	"time"

	"github.com/bengalm/mkk/pkg/gridmgr"
	"github.com/bengalm/mkk/pkg/paper"
	"github.com/bengalm/mkk/pkg/repository"
	"github.com/bengalm/mkk/pkg/strategy"
	"github.com/bengalm/mkk/pkg/strategy/grid"
	"github.com/bengalm/mkk/pkg/trader"
	"github.com/rs/zerolog/log"
)

// Server provides the web API and dashboard.
type Server struct {
	host     string
	port     int
	token    string
	grids    *gridmgr.Manager
	repo     *repository.Repository
	trader   *trader.Engine
	paper    *paper.PaperEngine
	strategy strategy.Strategy
	mux      *http.ServeMux
}

// SetStrategy sets the active strategy for stats endpoint.
func (s *Server) SetStrategy(st strategy.Strategy) { s.strategy = st }

// SetGrids enables the grid endpoints.
func (s *Server) SetGrids(m *gridmgr.Manager) { s.grids = m }

// NewServer creates a new web server. An empty token makes it read-only.
func NewServer(host string, port int, token string, repo *repository.Repository) *Server {
	s := &Server{
		host:  host,
		token: token,
		port:  port,
		repo:  repo,
		mux:   http.NewServeMux(),
	}
	s.routes()
	return s
}

// SetTrader sets the live trading engine.
func (s *Server) SetTrader(t *trader.Engine) { s.trader = t }

// SetPaper sets the paper trading engine.
func (s *Server) SetPaper(p *paper.PaperEngine) { s.paper = p }

// Start starts the HTTP server.
func (s *Server) Start() error {
	addr := net.JoinHostPort(s.host, strconv.Itoa(s.port))
	log.Info().Str("addr", addr).Bool("control", s.token != "").Msg("Web server starting")
	srv := &http.Server{Addr: addr, Handler: s.auth(s.mux), ReadHeaderTimeout: 10 * time.Second}
	return srv.ListenAndServe()
}

// auth requires the token, where one is set, for everything but the page
// itself. The token travels in a header, so other sites cannot forge requests.
func (s *Server) auth(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if s.token != "" && strings.HasPrefix(r.URL.Path, "/api/") {
			got := sha256.Sum256([]byte(strings.TrimPrefix(r.Header.Get("Authorization"), "Bearer ")))
			want := sha256.Sum256([]byte(s.token))
			if subtle.ConstantTimeCompare(got[:], want[:]) != 1 {
				s.errorResponse(w, http.StatusUnauthorized, "需要访问令牌")
				return
			}
		}
		next.ServeHTTP(w, r)
	})
}

func (s *Server) routes() {
	s.mux.HandleFunc("GET /api/grids", s.handleGrids)
	s.mux.HandleFunc("GET /api/grids/candles", s.handleGridCandles)
	s.mux.HandleFunc("GET /api/equity", s.handleEquity)
	s.mux.HandleFunc("GET /api/grids/candidates", s.handleCandidates)
	s.mux.HandleFunc("GET /api/ai", s.handleAI)
	s.mux.HandleFunc("POST /api/ai/interval", s.control(s.handleAIInterval))
	s.mux.HandleFunc("POST /api/ai/run", s.control(s.handleAIRun))
	s.mux.HandleFunc("GET /api/screen", s.handleScreen)
	s.mux.HandleFunc("POST /api/screen", s.control(s.handleScreenRun))
	s.mux.HandleFunc("POST /api/grids/recommend", s.control(s.handleRecommend))
	s.mux.HandleFunc("POST /api/grids/start", s.control(s.handleGridStart))
	s.mux.HandleFunc("POST /api/grids/update", s.control(s.handleGridUpdate))
	s.mux.HandleFunc("POST /api/grids/direction", s.control(s.handleGridDirection))
	s.mux.HandleFunc("POST /api/grids/stop", s.control(s.handleGridStop))

	// API endpoints
	s.mux.HandleFunc("/api/status", s.handleStatus)
	s.mux.HandleFunc("/api/positions", s.handlePositions)
	s.mux.HandleFunc("/api/trades", s.handleTrades)
	s.mux.HandleFunc("/api/pnl", s.handlePnL)
	s.mux.HandleFunc("/api/balance", s.handleBalance)
	s.mux.HandleFunc("/api/strategies", s.handleStrategies)
	s.mux.HandleFunc("/api/candles", s.handleCandles)
	s.mux.HandleFunc("/api/strategy/stats", s.handleStrategyStats)

	// Dashboard
	s.mux.Handle("/", dashboard())
}

// control guards endpoints that move money: they do not exist without a token.
func (s *Server) control(h http.HandlerFunc) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		if s.token == "" {
			s.errorResponse(w, http.StatusForbidden, "页面控制未开启：请在 config.yaml 设置 server.token 后重启")
			return
		}
		if s.grids == nil {
			s.errorResponse(w, http.StatusServiceUnavailable, "当前没有运行 mkk trade grid")
			return
		}
		r.Body = http.MaxBytesReader(w, r.Body, 4096)
		h(w, r)
	}
}

func (s *Server) handleGrids(w http.ResponseWriter, r *http.Request) {
	resp := map[string]interface{}{"available": s.grids != nil, "control": s.grids != nil && s.token != "", "grids": []gridmgr.View{}}
	if s.grids != nil {
		resp["testnet"] = s.grids.Testnet()
		resp["daily"] = s.grids.Daily()
		resp["grids"] = s.grids.List()
	}
	s.jsonResponse(w, resp)
}

func (s *Server) handleCandidates(w http.ResponseWriter, r *http.Request) {
	if s.grids == nil {
		s.errorResponse(w, http.StatusServiceUnavailable, "当前没有运行 mkk trade grid")
		return
	}
	list, live, err := s.grids.Candidates()
	if err != nil {
		s.errorResponse(w, http.StatusBadGateway, err.Error())
		return
	}
	s.jsonResponse(w, map[string]interface{}{"candidates": list, "live": live})
}

func (s *Server) handleGridStart(w http.ResponseWriter, r *http.Request) {
	var req struct {
		gridmgr.Settings
		Adopt bool `json:"adopt"`
	}
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		s.errorResponse(w, http.StatusBadRequest, "请求格式错误")
		return
	}
	switch err := s.grids.Start(req.Settings, req.Adopt); {
	case errors.Is(err, gridmgr.ErrPositionExists):
		s.errorResponse(w, http.StatusConflict, err.Error())
	case err != nil:
		s.errorResponse(w, http.StatusBadRequest, err.Error())
	default:
		s.jsonResponse(w, map[string]bool{"ok": true})
	}
}

func (s *Server) handleGridUpdate(w http.ResponseWriter, r *http.Request) {
	var req gridmgr.Change
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		s.errorResponse(w, http.StatusBadRequest, "请求格式错误")
		return
	}
	plan, err := s.grids.Update(req)
	if err != nil {
		s.errorResponse(w, http.StatusBadRequest, err.Error())
		return
	}
	s.jsonResponse(w, plan)
}

func (s *Server) handleGridDirection(w http.ResponseWriter, r *http.Request) {
	var req struct {
		Pair          string `json:"pair"`
		Direction     string `json:"direction"`
		CloseOpposite bool   `json:"close_opposite"`
	}
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		s.errorResponse(w, http.StatusBadRequest, "请求格式错误")
		return
	}
	switch err := s.grids.SetDirection(req.Pair, req.Direction, req.CloseOpposite); {
	case errors.Is(err, grid.ErrOppositePosition):
		s.errorResponse(w, http.StatusConflict, err.Error())
	case err != nil:
		s.errorResponse(w, http.StatusBadRequest, err.Error())
	default:
		s.jsonResponse(w, map[string]bool{"ok": true})
	}
}

func (s *Server) handleGridStop(w http.ResponseWriter, r *http.Request) {
	var req struct {
		Pair string `json:"pair"`
		// A pointer: whether to close the position must be said explicitly
		ClosePosition *bool `json:"close_position"`
	}
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil || req.ClosePosition == nil {
		s.errorResponse(w, http.StatusBadRequest, "请求格式错误")
		return
	}
	if err := s.grids.Stop(req.Pair, *req.ClosePosition); err != nil {
		s.errorResponse(w, http.StatusBadRequest, err.Error())
		return
	}
	s.jsonResponse(w, map[string]bool{"ok": true})
}

func (s *Server) handleScreen(w http.ResponseWriter, r *http.Request) {
	if s.grids == nil {
		s.errorResponse(w, http.StatusServiceUnavailable, "当前没有运行 mkk trade grid")
		return
	}
	s.jsonResponse(w, s.grids.Screening())
}

func (s *Server) handleScreenRun(w http.ResponseWriter, r *http.Request) {
	view, err := s.grids.Screen()
	if err != nil {
		s.errorResponse(w, http.StatusBadGateway, err.Error())
		return
	}
	s.jsonResponse(w, view)
}

func (s *Server) handleRecommend(w http.ResponseWriter, r *http.Request) {
	var req struct {
		Pair string `json:"pair"`
		AI   bool   `json:"ai"`
	}
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil || req.Pair == "" {
		s.errorResponse(w, http.StatusBadRequest, "请求格式错误")
		return
	}
	rec, err := s.grids.Recommend(r.Context(), req.Pair, req.AI)
	if err != nil {
		s.errorResponse(w, http.StatusBadGateway, err.Error())
		return
	}
	s.jsonResponse(w, rec)
}

func (s *Server) handleAI(w http.ResponseWriter, r *http.Request) {
	if s.grids == nil {
		s.jsonResponse(w, gridmgr.AIView{Pairs: []gridmgr.AdviceView{}})
		return
	}
	s.jsonResponse(w, s.grids.AI())
}

func (s *Server) handleAIInterval(w http.ResponseWriter, r *http.Request) {
	var req struct {
		Minutes *int `json:"minutes"`
	}
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil || req.Minutes == nil {
		s.errorResponse(w, http.StatusBadRequest, "请求格式错误")
		return
	}
	if err := s.grids.SetAIInterval(*req.Minutes); err != nil {
		s.errorResponse(w, http.StatusBadRequest, err.Error())
		return
	}
	s.jsonResponse(w, s.grids.AI())
}

func (s *Server) handleAIRun(w http.ResponseWriter, r *http.Request) {
	if err := s.grids.AskNow(); err != nil {
		s.errorResponse(w, http.StatusBadRequest, err.Error())
		return
	}
	s.jsonResponse(w, map[string]bool{"ok": true})
}

func (s *Server) handleStatus(w http.ResponseWriter, r *http.Request) {
	status := map[string]interface{}{
		"status":    "running",
		"timestamp": time.Now().Format(time.RFC3339),
	}
	if s.trader != nil {
		status["trader"] = s.trader.GetStats()
	}
	if s.paper != nil {
		status["paper"] = s.paper.Summary()
	}
	s.jsonResponse(w, status)
}

func (s *Server) handlePositions(w http.ResponseWriter, r *http.Request) {
	if s.trader != nil {
		s.jsonResponse(w, s.trader.GetPositions())
		return
	}
	if s.paper != nil {
		s.jsonResponse(w, s.paper.GetPositions())
		return
	}

	// Fallback to DB
	positions, err := s.repo.GetOpenPositions()
	if err != nil {
		s.errorResponse(w, http.StatusInternalServerError, err.Error())
		return
	}
	s.jsonResponse(w, positions)
}

func (s *Server) handleTrades(w http.ResponseWriter, r *http.Request) {
	trades, err := s.repo.GetTradeHistory(100)
	if err != nil {
		s.errorResponse(w, http.StatusInternalServerError, err.Error())
		return
	}
	s.jsonResponse(w, trades)
}

func (s *Server) handlePnL(w http.ResponseWriter, r *http.Request) {
	summary, err := s.repo.GetPnLSummary(30)
	if err != nil {
		s.errorResponse(w, http.StatusInternalServerError, err.Error())
		return
	}
	s.jsonResponse(w, summary)
}

func (s *Server) handleBalance(w http.ResponseWriter, r *http.Request) {
	if s.paper != nil {
		s.jsonResponse(w, map[string]interface{}{
			"balance": s.paper.GetBalance(),
			"equity":  s.paper.GetEquity(),
		})
		return
	}
	s.errorResponse(w, http.StatusNotImplemented, "no paper engine")
}

func (s *Server) handleStrategies(w http.ResponseWriter, r *http.Request) {
	s.jsonResponse(w, map[string]interface{}{
		"strategies": []string{"grid", "dca", "rsi"},
	})
}

func (s *Server) handleStrategyStats(w http.ResponseWriter, r *http.Request) {
	if s.grids != nil {
		for _, v := range s.grids.List() {
			if v.Stats != nil {
				s.jsonResponse(w, v.Stats)
				return
			}
		}
	}
	if s.strategy == nil {
		s.errorResponse(w, http.StatusNotFound, "no active strategy")
		return
	}
	s.jsonResponse(w, s.strategy.Stats())
}

func (s *Server) handleCandles(w http.ResponseWriter, r *http.Request) {
	pair := r.URL.Query().Get("pair")
	timeframe := r.URL.Query().Get("timeframe")
	if pair == "" {
		pair = "BTC-USDT"
	}
	if timeframe == "" {
		timeframe = "1h"
	}

	candles, err := s.repo.GetCandles(pair, timeframe, time.Now().Add(-72*time.Hour), time.Now(), 500)
	if err != nil {
		s.errorResponse(w, http.StatusInternalServerError, err.Error())
		return
	}
	s.jsonResponse(w, candles)
}

// dashboard serves the built page. File names under assets/ contain a hash of
// their content, so browsers may keep them; the page itself must stay fresh.
func dashboard() http.Handler {
	files, err := fs.Sub(dist, "dist")
	if err != nil {
		panic(err) // embedded at build time
	}
	server := http.FileServerFS(files)
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		h := w.Header()
		h.Set("X-Frame-Options", "DENY") // no clicking "close position" through a frame
		h.Set("X-Content-Type-Options", "nosniff")
		h.Set("Content-Security-Policy", "default-src 'self'; style-src 'self' 'unsafe-inline'; img-src 'self' data:; frame-ancestors 'none'")
		if strings.HasPrefix(r.URL.Path, "/assets/") {
			h.Set("Cache-Control", "public, max-age=31536000, immutable")
		} else {
			h.Set("Cache-Control", "no-cache")
		}
		server.ServeHTTP(w, r)
	})
}

// handleEquity returns the equity history of the last ?hours.
func (s *Server) handleEquity(w http.ResponseWriter, r *http.Request) {
	hours, err := strconv.Atoi(r.URL.Query().Get("hours"))
	if err != nil || hours < 1 || hours > 24*365 {
		s.errorResponse(w, http.StatusBadRequest, "hours 必须在 1 到 8760 之间")
		return
	}
	account := "live"
	if s.grids != nil && s.grids.Testnet() {
		account = "demo"
	}
	points, err := s.repo.GetEquity(account, time.Now().Add(-time.Duration(hours)*time.Hour), 300)
	if err != nil {
		s.errorResponse(w, http.StatusInternalServerError, err.Error())
		return
	}
	s.jsonResponse(w, points)
}

func (s *Server) handleGridCandles(w http.ResponseWriter, r *http.Request) {
	if s.grids == nil {
		s.errorResponse(w, http.StatusServiceUnavailable, "当前没有运行 mkk trade grid")
		return
	}
	candles, err := s.grids.Candles(r.URL.Query().Get("pair"), r.URL.Query().Get("timeframe"))
	if err != nil {
		s.errorResponse(w, http.StatusBadGateway, err.Error())
		return
	}
	s.jsonResponse(w, candles)
}

func (s *Server) jsonResponse(w http.ResponseWriter, data interface{}) {
	w.Header().Set("Content-Type", "application/json")
	json.NewEncoder(w).Encode(data)
}

func (s *Server) errorResponse(w http.ResponseWriter, code int, msg string) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(code)
	json.NewEncoder(w).Encode(map[string]string{"error": msg})
}

// dist is the built dashboard; its source is in /web (npm run build).
//
//go:embed all:dist
var dist embed.FS

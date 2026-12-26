package gridmgr

import (
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"strings"
	"sync"
	"time"

	"github.com/bengalm/mkk/pkg/exchange"
	"github.com/rs/zerolog/log"
)

const (
	topN        = 10
	rankingTTL  = time.Hour
	rankingWait = 5 * time.Minute // before asking again after a failure
)

// rankingURL lists coins by market cap. Only the first ten that OKX offers as
// USDT perpetual are used; the rest makes up for stablecoins and missing ones.
var rankingURL = "https://api.coingecko.com/api/v3/coins/markets?vs_currency=usd&order=market_cap_desc&per_page=50&page=1"

// fallbackRanking is used until the ranking could be fetched once.
var fallbackRanking = []coin{
	{Symbol: "btc"}, {Symbol: "eth"}, {Symbol: "bnb"}, {Symbol: "xrp"}, {Symbol: "sol"},
	{Symbol: "trx"}, {Symbol: "doge"}, {Symbol: "ada"}, {Symbol: "link"}, {Symbol: "xlm"},
	{Symbol: "bch"}, {Symbol: "ltc"}, {Symbol: "avax"},
}

type coin struct {
	Symbol    string  `json:"symbol"`
	Name      string  `json:"name"`
	Price     float64 `json:"current_price"`
	MarketCap float64 `json:"market_cap"`
}

type market struct {
	mu    sync.Mutex
	coins []coin
	next  time.Time // when to fetch again
}

// Candidate is a pair offered on the dashboard.
type Candidate struct {
	Pair        string  `json:"pair"`
	Name        string  `json:"name"`
	Price       float64 `json:"price"`
	MarketCap   float64 `json:"market_cap"`
	MaxLeverage int     `json:"max_leverage"`
	// UnitUSDT is the value of the smallest order, for estimating the margin
	UnitUSDT float64 `json:"unit_usdt"`
}

// Candidates returns the ten largest coins that trade as USDT perpetual on OKX,
// without stablecoins. live is false when the built-in ranking had to be used.
func (m *Manager) Candidates() (list []Candidate, live bool, err error) {
	swaps, err := m.swaps()
	if err != nil {
		return nil, false, err
	}
	coins, live := m.market.ranking()
	for _, c := range coins {
		sym := strings.ToUpper(c.Symbol)
		inst, ok := swaps[sym+"-USDT-SWAP"]
		if !ok || strings.Contains(sym, "USD") || sym == "DAI" {
			continue
		}
		list = append(list, Candidate{
			Pair: inst.Pair, Name: c.Name, Price: c.Price, MarketCap: c.MarketCap,
			MaxLeverage: inst.MaxLeverage, UnitUSDT: inst.MinSize * inst.CtVal * c.Price,
		})
		if len(list) == topN {
			break
		}
	}
	return list, live, nil
}

func (m *Manager) swaps() (map[string]exchange.Instrument, error) {
	src, ok := m.opt.Exchange.(interface {
		Swaps() (map[string]exchange.Instrument, error)
	})
	if !ok {
		return nil, errors.New("交易所不支持列出合约")
	}
	all, err := src.Swaps()
	if err != nil {
		return nil, fmt.Errorf("查询 OKX 合约失败: %w", err)
	}
	return all, nil
}

func (m *Manager) isCandidate(pair string) (bool, error) {
	list, _, err := m.Candidates()
	for _, c := range list {
		if c.Pair == pair {
			return true, nil
		}
	}
	return false, err
}

func (k *market) ranking() ([]coin, bool) {
	k.mu.Lock()
	defer k.mu.Unlock()
	if time.Now().After(k.next) {
		coins, err := fetchRanking()
		if err != nil {
			log.Warn().Err(err).Msg("Market cap ranking unavailable")
			k.next = time.Now().Add(rankingWait)
		} else {
			k.coins, k.next = coins, time.Now().Add(rankingTTL)
		}
	}
	if k.coins == nil {
		return fallbackRanking, false
	}
	return k.coins, true
}

func fetchRanking() ([]coin, error) {
	client := &http.Client{Timeout: 10 * time.Second}
	resp, err := client.Get(rankingURL)
	if err != nil {
		return nil, err
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		return nil, fmt.Errorf("status %s", resp.Status)
	}
	var coins []coin
	if err := json.NewDecoder(resp.Body).Decode(&coins); err != nil {
		return nil, err
	}
	if len(coins) < topN {
		return nil, fmt.Errorf("only %d coins", len(coins))
	}
	return coins, nil
}

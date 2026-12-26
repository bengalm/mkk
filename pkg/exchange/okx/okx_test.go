package okx

import (
	"encoding/json"
	"io"
	"net"
	"net/http"
	"strings"
	"testing"
	"time"

	"github.com/bengalm/mkk/pkg/exchange"
	"github.com/gorilla/websocket"
)

type rt func(*http.Request) string

func (f rt) RoundTrip(r *http.Request) (*http.Response, error) {
	return &http.Response{StatusCode: 200, Header: http.Header{}, Body: io.NopCloser(strings.NewReader(f(r)))}, nil
}

func testClient(t *testing.T, f rt) *OKXExchange {
	t.Helper()
	o, err := New(Config{APIKey: "0123456789", SecretKey: "s", Passphrase: "p"})
	if err != nil {
		t.Fatal(err)
	}
	o.httpClient.Transport = f
	return o
}

func limitOrders(n int) []exchange.OrderRequest {
	reqs := make([]exchange.OrderRequest, n)
	for i := range reqs {
		reqs[i] = exchange.OrderRequest{Pair: "SOL-USDT-SWAP", Side: exchange.Buy, Type: exchange.OrderLimit, Price: float64(i + 1), Amount: 1}
	}
	return reqs
}

func TestBatchPartialSuccessReturnsAccepted(t *testing.T) {
	o := testClient(t, func(*http.Request) string {
		return `{"code":"2","msg":"","data":[{"ordId":"a","sCode":"0"},{"ordId":"","sCode":"51008","sMsg":"no margin"},{"ordId":"c","sCode":"0"}]}`
	})
	got, err := o.BatchPlaceOrders(limitOrders(3))
	if err != nil {
		t.Fatal(err)
	}
	if len(got) != 2 || got[0].Price != 1 || got[1].ID != "c" || got[1].Price != 3 {
		t.Fatalf("got %+v", got)
	}
}

func TestBatchSplitsOverLimit(t *testing.T) {
	var sizes []int
	o := testClient(t, func(r *http.Request) string {
		var body []json.RawMessage
		json.NewDecoder(r.Body).Decode(&body)
		sizes = append(sizes, len(body))
		return `{"code":"0","data":[` + strings.TrimSuffix(strings.Repeat(`{"ordId":"x","sCode":"0"},`, len(body)), ",") + `]}`
	})
	got, err := o.BatchPlaceOrders(limitOrders(45))
	if err != nil || len(got) != 45 {
		t.Fatalf("got %d orders, err=%v", len(got), err)
	}
	if len(sizes) != 3 || sizes[0] != 20 || sizes[2] != 5 {
		t.Fatalf("chunks %v", sizes)
	}
}

func TestReconcileDeliversPnLAndFeeOnce(t *testing.T) {
	fail := false
	o := testClient(t, func(*http.Request) string {
		if fail {
			return `{"code":"50011","msg":"rate limit","data":[]}`
		}
		return `{"code":"0","data":[{"ordId":"1","instId":"SOL-USDT-SWAP","side":"sell","accFillSz":"2","state":"filled","avgPx":"10","fee":"-0.1","pnl":"1.5","uTime":"1700000000000"}]}`
	})
	var got []exchange.Trade
	o.orderHandlers = append(o.orderHandlers, func(tr exchange.Trade) { got = append(got, tr) })

	fail = true
	o.reconcileFills()
	if o.lastReconcileTS != 0 {
		t.Fatal("window advanced after a failed query")
	}
	fail = false
	o.reconcileFills()
	o.lastReconcileTS = 0
	o.reconcileFills()
	if len(got) != 1 || got[0].PnL != 1.5 || got[0].Fee != -0.1 || got[0].Amount != 2 {
		t.Fatalf("got %+v", got)
	}
}

func TestNormalizeBar(t *testing.T) {
	for in, want := range map[string]string{"1h": "1H", "4H": "4H", "1d": "1D", "15m": "15m", "1M": "1M", "": ""} {
		if got := normalizeBar(in); got != want {
			t.Errorf("%q → %q, want %q", in, got, want)
		}
	}
}

// The first dial fails; the stream must still come up once the server does.
func TestStreamRecoversFromFailedFirstDial(t *testing.T) {
	l, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	addr := l.Addr().String()
	l.Close()

	done := make(chan struct{})
	defer close(done)
	got := make(chan struct{}, 1)
	s := newWSStream("test", "ws://"+addr, done)
	if err := s.subscribe("tickers", "X", func(json.RawMessage) { got <- struct{}{} }); err != nil {
		t.Fatal(err)
	}

	l, err = net.Listen("tcp", addr)
	if err != nil {
		t.Skip("port was taken:", err)
	}
	srv := &http.Server{Handler: http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		c, err := (&websocket.Upgrader{}).Upgrade(w, r, nil)
		if err != nil {
			return
		}
		c.ReadMessage() // subscribe request
		c.WriteMessage(websocket.TextMessage, []byte(`{"arg":{"channel":"tickers","instId":"X"},"data":[{}]}`))
	})}
	go srv.Serve(l)
	defer srv.Close()

	select {
	case <-got:
	case <-time.After(10 * time.Second):
		t.Fatal("no data after the server came up")
	}
}

func TestSetStopLossReplacesOnlyOwn(t *testing.T) {
	var cancelled []string
	var placed map[string]interface{}
	o := testClient(t, func(r *http.Request) string {
		switch r.URL.Path {
		case "/api/v5/trade/orders-algo-pending":
			return `{"code":"0","data":[{"algoId":"1","algoClOrdId":"mkkslabc"},{"algoId":"2","algoClOrdId":""}]}`
		case "/api/v5/trade/cancel-algos":
			var b []map[string]string
			json.NewDecoder(r.Body).Decode(&b)
			cancelled = append(cancelled, b[0]["algoId"])
			return `{"code":"0","data":[{"algoId":"1","sCode":"0"}]}`
		}
		json.NewDecoder(r.Body).Decode(&placed)
		return `{"code":"0","data":[{"algoId":"3","sCode":"0"}]}`
	})
	if err := o.SetStopLoss("SOL-USDT-SWAP", exchange.Buy, 95.5); err != nil {
		t.Fatal(err)
	}
	if len(cancelled) != 1 || cancelled[0] != "1" {
		t.Fatalf("cancelled %v", cancelled)
	}
	if placed["side"] != "sell" || placed["slTriggerPx"] != "95.5" || placed["closeFraction"] != "1" || placed["reduceOnly"] != true {
		t.Fatalf("placed %v", placed)
	}
}

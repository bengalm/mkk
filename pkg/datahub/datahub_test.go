package datahub

import (
	"context"
	"fmt"
	"net/http"
	"net/http/httptest"
	"testing"
)

func TestSnapshot(t *testing.T) {
	body := ""
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("X-Datahub-Token") != "tok" {
			w.WriteHeader(http.StatusUnauthorized)
			return
		}
		if r.URL.Path != "/api/snapshot" || r.URL.Query().Get("inst") != "SOL-USDT-SWAP" {
			t.Errorf("%s", r.URL)
		}
		fmt.Fprint(w, body)
	}))
	defer srv.Close()
	get := func(token string) (Snapshot, error) {
		return New(srv.URL+"/", token).Snapshot(context.Background(), "SOL-USDT-SWAP")
	}
	const data = `{"liqmap":{"px":60,"long_clusters":[{"lo":57,"hi":58,"center":57.5,"notional_musd":12.5,"dist":0.033}],"short_clusters":null,"nearest_long":{"center":57.5},"nearest_short":null},
	"market":{"oi":{"chg_15m_pct":-1},"book":{"bid_usd_1pct":5e6,"ask_usd_1pct":4e6},"ls_ratio":1.8,"basis_bp":-3},"stale_s":{"liqmap":%d,"market":%d}}`

	body = fmt.Sprintf(data, 0, 30)
	s, err := get("tok\n")
	if err != nil || s.Liq == nil || s.Liq.Long[0].Notional != 12.5 || s.Liq.NearestShort != nil || s.Market.LongShort != 1.8 {
		t.Fatalf("%+v %v", s, err)
	}
	body = fmt.Sprintf(data, 3600, 0)
	if s, err = get("tok"); err != nil || s.Liq != nil || s.Market == nil {
		t.Fatalf("old section used: %+v %v", s, err)
	}
	body = fmt.Sprintf(data, -1, -1)
	if _, err = get("tok"); err == nil {
		t.Fatal("no data accepted")
	}
	if _, err = get("bad"); err == nil {
		t.Fatal("bad token accepted")
	}
}

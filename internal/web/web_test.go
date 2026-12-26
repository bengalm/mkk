package web

import (
	"net/http"
	"net/http/httptest"
	"regexp"
	"strings"
	"testing"

	"github.com/bengalm/mkk/pkg/gridmgr"
)

func call(s *Server, method, path, token string) int {
	r := httptest.NewRequest(method, path, strings.NewReader(`{}`))
	if token != "" {
		r.Header.Set("Authorization", "Bearer "+token)
	}
	w := httptest.NewRecorder()
	s.auth(s.mux).ServeHTTP(w, r)
	return w.Code
}

func TestAuth(t *testing.T) {
	const token = "0123456789abcdef"
	open, locked := NewServer("", 0, "", nil), NewServer("", 0, token, nil)
	for _, s := range []*Server{open, locked} {
		s.SetGrids(gridmgr.New(gridmgr.Options{}))
	}
	for _, c := range []struct {
		s            *Server
		method, path string
		token        string
		want         int
	}{
		{open, "GET", "/api/grids", "", http.StatusOK},
		{open, "POST", "/api/grids/start", "", http.StatusForbidden},
		{open, "POST", "/api/grids/stop", "", http.StatusForbidden},
		{open, "POST", "/api/grids/update", "", http.StatusForbidden},
		{locked, "GET", "/", "", http.StatusOK},
		{locked, "GET", "/api/grids", "", http.StatusUnauthorized},
		{locked, "GET", "/api/trades", "wrong", http.StatusUnauthorized},
		{locked, "POST", "/api/grids/start", "wrong", http.StatusUnauthorized},
		{locked, "POST", "/api/grids/start", token, http.StatusBadRequest},
		{locked, "POST", "/api/grids/stop", token, http.StatusBadRequest},
		{locked, "GET", "/api/grids", token, http.StatusOK},
		{open, "POST", "/api/ai/interval", "", http.StatusForbidden},
		{open, "POST", "/api/ai/run", "", http.StatusForbidden},
		{open, "POST", "/api/grids/direction", "", http.StatusForbidden},
		{locked, "POST", "/api/grids/direction", token, http.StatusBadRequest},
		{open, "POST", "/api/screen", "", http.StatusForbidden},
		{open, "POST", "/api/grids/recommend", "", http.StatusForbidden},
		{locked, "GET", "/api/screen", "", http.StatusUnauthorized},
		{locked, "GET", "/api/screen", token, http.StatusOK},
		{locked, "POST", "/api/grids/recommend", token, http.StatusBadRequest},
		{locked, "GET", "/api/ai", "", http.StatusUnauthorized},
		{locked, "GET", "/api/ai", token, http.StatusOK},
		{locked, "POST", "/api/ai/interval", token, http.StatusBadRequest},
		{locked, "GET", "/api/equity?hours=24", "", http.StatusUnauthorized},
		{locked, "GET", "/api/equity?hours=0", token, http.StatusBadRequest},
		{locked, "GET", "/api/grids/candles?pair=X&timeframe=1H", "", http.StatusUnauthorized},
		{locked, "GET", "/api/grids/candles?pair=X&timeframe=1H", token, http.StatusBadGateway}, // no such grid
	} {
		if got := call(c.s, c.method, c.path, c.token); got != c.want {
			t.Errorf("%s %s token=%q: %d, want %d", c.method, c.path, c.token, got, c.want)
		}
	}
}

// The page and every file it refers to must be in the binary.
func TestDashboardIsEmbedded(t *testing.T) {
	h := dashboard()
	get := func(path string) *httptest.ResponseRecorder {
		w := httptest.NewRecorder()
		h.ServeHTTP(w, httptest.NewRequest("GET", path, nil))
		return w
	}
	page := get("/")
	if page.Code != http.StatusOK || page.Header().Get("Cache-Control") != "no-cache" {
		t.Fatal(page.Code, page.Header())
	}
	assets := regexp.MustCompile(`/assets/[^"]+`).FindAllString(page.Body.String(), -1)
	if len(assets) < 2 {
		t.Fatal("no assets in the page")
	}
	for _, a := range assets {
		if w := get(a); w.Code != http.StatusOK || w.Body.Len() == 0 {
			t.Errorf("%s: %d; run npm run build in web/", a, w.Code)
		}
	}
}

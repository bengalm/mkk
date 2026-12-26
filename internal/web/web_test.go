package web

import (
	"net/http"
	"net/http/httptest"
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
	} {
		if got := call(c.s, c.method, c.path, c.token); got != c.want {
			t.Errorf("%s %s token=%q: %d, want %d", c.method, c.path, c.token, got, c.want)
		}
	}
}

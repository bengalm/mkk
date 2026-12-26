package ai

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
)

func TestAnalyze(t *testing.T) {
	answer := func(content, finish string) string {
		return fmt.Sprintf(`{"choices":[{"finish_reason":%q,"message":{"role":"assistant","content":%q}}]}`, finish, content)
	}
	const good = `{"direction":"Long","confidence":0.7,"reason":"EMA20 > EMA50"}`
	for name, c := range map[string]struct {
		status int
		body   string
		want   string // part of the error; empty = success
	}{
		"plain":         {200, answer(good, "stop"), ""},
		"fenced":        {200, answer("```json\n"+good+"\n```", "stop"), ""},
		"cut off":       {200, answer(good, "length"), "length"},
		"prose":         {200, answer("看多", "stop"), "JSON"},
		"bad direction": {200, answer(`{"direction":"up","confidence":0.7}`, "stop"), "方向无效"},
		"percent":       {200, answer(`{"direction":"long","confidence":70}`, "stop"), "把握"},
		"no confidence": {200, answer(`{"direction":"long"}`, "stop"), "把握"},
		"api error":     {429, `{"error":{"code":"1113","message":"余额不足"}}`, "1113"},
		"numeric code":  {200, `{"error":{"code":42,"message":"x"}}`, "42"},
		"gateway":       {502, `<html>`, "502"},
		"empty":         {200, `{}`, "无法识别"},
	} {
		t.Run(name, func(t *testing.T) {
			var got map[string]interface{}
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if r.URL.Path != "/v4/chat/completions" || r.Header.Get("Authorization") != "Bearer secret-key" {
					t.Errorf("%s %v", r.URL.Path, r.Header)
				}
				json.NewDecoder(r.Body).Decode(&got)
				w.WriteHeader(c.status)
				fmt.Fprint(w, c.body)
			}))
			defer srv.Close()
			trend, err := New(Config{BaseURL: srv.URL + "/v4/", APIKey: "secret-key", Model: "m", ReasoningEffort: "high"}).Analyze(context.Background(), "data")
			if got["model"] != "m" || got["reasoning_effort"] != "high" {
				t.Errorf("request %v", got)
			}
			if c.want == "" {
				if err != nil || trend.Direction != "long" || trend.Confidence != 0.7 || strings.ContainsAny(trend.Reason, "<>&") {
					t.Fatalf("%+v %v", trend, err)
				}
			} else if err == nil || !strings.Contains(err.Error(), c.want) || strings.Contains(err.Error(), "secret-key") {
				t.Fatalf("error %v, want %q", err, c.want)
			}
		})
	}
}

func TestSuggest(t *testing.T) {
	content := ""
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		fmt.Fprintf(w, `{"choices":[{"finish_reason":"stop","message":{"content":%q}}]}`, content)
	}))
	defer srv.Close()
	c := New(Config{BaseURL: srv.URL, APIKey: "k", Model: "m"})
	for in, ok := range map[string]bool{
		`{"direction":"both","spacing_pct":0.8,"levels":12,"leverage":3,"reason":"r"}`: true,
		`{"direction":"neutral","spacing_pct":0.8,"levels":12,"leverage":3}`:           false,
		`{"direction":"both","levels":12,"leverage":3}`:                                false,
		`{"direction":"both","spacing_pct":-1,"levels":12,"leverage":3}`:               false,
	} {
		content = in
		if s, err := c.Suggest(context.Background(), "x"); (err == nil) != ok {
			t.Errorf("%s: %+v %v", in, s, err)
		}
	}
}

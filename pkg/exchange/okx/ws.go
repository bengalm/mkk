package okx

import (
	"encoding/json"
	"strings"
	"sync"
	"time"

	"github.com/gorilla/websocket"
	"github.com/rs/zerolog/log"
)

const (
	wsHostLive = "wss://ws.okx.com/ws/v5/"
	wsHostDemo = "wss://wspap.okx.com/ws/v5/"

	wsPingInterval = 20 * time.Second // OKX drops connections idle for 30s
	wsReadTimeout  = 60 * time.Second
	wsWriteTimeout = 10 * time.Second
	wsMaxBackoff   = 30 * time.Second
)

// wsURL returns the endpoint for a service ("public", "business", "private").
func wsURL(testnet bool, service string) string {
	if testnet {
		return wsHostDemo + service
	}
	return wsHostLive + service
}

// wsStream is an unauthenticated market-data connection that keeps itself
// alive and re-subscribes after a disconnect until done is closed.
type wsStream struct {
	name string
	url  string
	done chan struct{}

	mu       sync.Mutex // guards the fields below and all writes to conn
	conn     *websocket.Conn
	started  bool
	handlers map[string]func(json.RawMessage) // "channel:instId" → handler
}

func newWSStream(name, url string, done chan struct{}) *wsStream {
	return &wsStream{name: name, url: url, done: done, handlers: make(map[string]func(json.RawMessage))}
}

// subscribe registers handler and never fails because of the network: if the
// first dial does not succeed it keeps retrying in the background. Stop-loss
// depends on these feeds, so one failed dial must not disable them for good.
func (s *wsStream) subscribe(channel, instID string, handler func(json.RawMessage)) error {
	s.mu.Lock()
	defer s.mu.Unlock()

	key := channel + ":" + instID
	if !s.started {
		conn, _, err := websocket.DefaultDialer.Dial(s.url, nil)
		if err != nil {
			log.Error().Err(err).Str("stream", s.name).Msg("OKX WS connect failed, retrying in background")
			conn = nil
		}
		s.conn = conn
		s.started = true
		go s.readLoop(conn)
		go s.pingLoop()
	}
	s.handlers[key] = handler
	if s.conn == nil {
		return nil // reconnecting; the new connection subscribes every handler
	}
	if err := s.writeSubscribe(s.conn, key); err != nil {
		// The connection is broken; the read loop will replace it
		log.Warn().Err(err).Str("stream", s.name).Msg("OKX WS subscribe failed, retrying on reconnect")
		s.conn.Close()
	}
	return nil
}

// unsubscribe is best effort: without a handler, late messages are ignored.
func (s *wsStream) unsubscribe(channel, instID string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	key := channel + ":" + instID
	if _, ok := s.handlers[key]; !ok {
		return
	}
	delete(s.handlers, key)
	if s.conn != nil {
		_ = s.write(s.conn, "unsubscribe", key)
	}
}

func (s *wsStream) writeSubscribe(conn *websocket.Conn, key string) error {
	return s.write(conn, "subscribe", key)
}

func (s *wsStream) write(conn *websocket.Conn, op, key string) error {
	channel, instID, _ := strings.Cut(key, ":")
	conn.SetWriteDeadline(time.Now().Add(wsWriteTimeout))
	return conn.WriteJSON(map[string]interface{}{
		"op":   op,
		"args": []map[string]string{{"channel": channel, "instId": instID}},
	})
}

func (s *wsStream) readLoop(conn *websocket.Conn) {
	if conn == nil {
		if conn = s.reconnect(); conn == nil {
			return
		}
	}
	for {
		conn.SetReadDeadline(time.Now().Add(wsReadTimeout))
		_, msg, err := conn.ReadMessage()
		if err != nil {
			if isShutdown(s.done) {
				return
			}
			log.Warn().Err(err).Str("stream", s.name).Msg("OKX WS disconnected, reconnecting...")
			if conn = s.reconnect(); conn == nil {
				return
			}
			continue
		}
		s.dispatch(msg)
	}
}

func (s *wsStream) dispatch(msg []byte) {
	if string(msg) == "pong" {
		return
	}
	var m struct {
		Event string `json:"event"`
		Code  string `json:"code"`
		Msg   string `json:"msg"`
		Arg   struct {
			Channel string `json:"channel"`
			InstID  string `json:"instId"`
		} `json:"arg"`
		Data json.RawMessage `json:"data"`
	}
	if err := json.Unmarshal(msg, &m); err != nil {
		log.Warn().Err(err).Str("stream", s.name).Msg("OKX WS: unparseable message")
		return
	}
	if m.Event == "error" {
		log.Error().Str("stream", s.name).Str("code", m.Code).Str("msg", m.Msg).Msg("OKX WS error event")
		return
	}
	if m.Data == nil {
		return
	}
	s.mu.Lock()
	h := s.handlers[m.Arg.Channel+":"+m.Arg.InstID]
	s.mu.Unlock()
	if h != nil {
		h(m.Data)
	}
}

// reconnect blocks until a new connection is up, or returns nil on shutdown.
func (s *wsStream) reconnect() *websocket.Conn {
	s.mu.Lock()
	if s.conn != nil {
		s.conn.Close()
		s.conn = nil
	}
	s.mu.Unlock()

	for backoff := time.Second; ; backoff = nextBackoff(backoff) {
		if !sleepOrDone(backoff, s.done) {
			return nil
		}
		conn, _, err := websocket.DefaultDialer.Dial(s.url, nil)
		if err != nil {
			log.Error().Err(err).Str("stream", s.name).Msg("OKX WS reconnect failed")
			continue
		}
		s.mu.Lock()
		if isShutdown(s.done) {
			s.mu.Unlock()
			conn.Close()
			return nil
		}
		for key := range s.handlers {
			if err = s.writeSubscribe(conn, key); err != nil {
				break
			}
		}
		if err != nil {
			s.mu.Unlock()
			conn.Close()
			log.Error().Err(err).Str("stream", s.name).Msg("OKX WS re-subscribe failed")
			continue
		}
		s.conn = conn
		s.mu.Unlock()
		log.Info().Str("stream", s.name).Msg("OKX WS reconnected")
		return conn
	}
}

func (s *wsStream) pingLoop() {
	ticker := time.NewTicker(wsPingInterval)
	defer ticker.Stop()
	for {
		select {
		case <-s.done:
			return
		case <-ticker.C:
			s.mu.Lock()
			if s.conn != nil {
				s.conn.SetWriteDeadline(time.Now().Add(wsWriteTimeout))
				s.conn.WriteMessage(websocket.TextMessage, []byte("ping"))
			}
			s.mu.Unlock()
		}
	}
}

// close drops the connection; done must already be closed.
func (s *wsStream) close() {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.conn != nil {
		s.conn.Close()
	}
}

func nextBackoff(d time.Duration) time.Duration {
	if d *= 2; d > wsMaxBackoff {
		return wsMaxBackoff
	}
	return d
}

// sleepOrDone waits for d and reports false if done closed first.
func sleepOrDone(d time.Duration, done chan struct{}) bool {
	select {
	case <-time.After(d):
		return true
	case <-done:
		return false
	}
}

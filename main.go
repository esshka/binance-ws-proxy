package main

import (
	"bufio"
	"context"
	"crypto/rand"
	"crypto/sha1"
	"crypto/tls"
	"encoding/base64"
	"encoding/binary"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"log"
	"math"
	"net"
	"net/http"
	"net/url"
	"os"
	"os/signal"
	"sort"
	"strings"
	"sync"
	"syscall"
	"time"
)

const (
	opContinuation = 0x0
	opText         = 0x1
	opBinary       = 0x2
	opClose        = 0x8
	opPing         = 0x9
	opPong         = 0xA

	closeNormalClosure   = 1000
	closeGoingAway       = 1001
	closeProtocolError   = 1002
	closeUnsupportedData = 1003
	closeMessageTooBig   = 1009

	websocketGUID = "258EAFA5-E914-47DA-95CA-C5AB0DC85B11"
)

var errClosed = errors.New("websocket closed")

type Config struct {
	ListenAddr      string
	UpstreamBase    string
	ClientBuffer    int
	PingInterval    time.Duration
	WriteTimeout    time.Duration
	ReadTimeout     time.Duration
	ReconnectMin    time.Duration
	ReconnectMax    time.Duration
	MaxMessageBytes int
}

func main() {
	cfg := Config{}
	flag.StringVar(&cfg.ListenAddr, "listen", "127.0.0.1:8080", "local listen address")
	flag.StringVar(&cfg.UpstreamBase, "binance-base", "wss://stream.binance.com:9443", "Binance websocket base URL")
	flag.IntVar(&cfg.ClientBuffer, "client-buffer", 512, "per-client outbound message buffer")
	flag.DurationVar(&cfg.PingInterval, "ping-interval", 30*time.Second, "how often to ping local websocket clients")
	flag.DurationVar(&cfg.WriteTimeout, "write-timeout", 15*time.Second, "write deadline for websocket writes")
	flag.DurationVar(&cfg.ReadTimeout, "read-timeout", 0, "optional read deadline for local websocket reads (0 disables)")
	flag.DurationVar(&cfg.ReconnectMin, "reconnect-min", time.Second, "minimum upstream reconnect backoff")
	flag.DurationVar(&cfg.ReconnectMax, "reconnect-max", 30*time.Second, "maximum upstream reconnect backoff")
	flag.IntVar(&cfg.MaxMessageBytes, "max-message-bytes", 16<<20, "maximum websocket message size in bytes")
	flag.Parse()

	if cfg.ClientBuffer < 1 {
		log.Fatal("-client-buffer must be >= 1")
	}
	if cfg.MaxMessageBytes < 1024 {
		log.Fatal("-max-message-bytes must be >= 1024")
	}
	if cfg.ReconnectMin <= 0 || cfg.ReconnectMax <= 0 || cfg.ReconnectMin > cfg.ReconnectMax {
		log.Fatal("invalid reconnect backoff settings")
	}

	rootCtx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	hub := NewHub(rootCtx, cfg)
	mux := http.NewServeMux()
	mux.HandleFunc("/healthz", func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "text/plain; charset=utf-8")
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte("ok\n"))
	})
	mux.HandleFunc("/stats", hub.handleStats)
	mux.HandleFunc("/ws", hub.handleWS)
	mux.HandleFunc("/ws/", hub.handleWS)
	mux.HandleFunc("/stream", hub.handleStream)
	mux.HandleFunc("/stream/", hub.handleStream)
	mux.HandleFunc("/", func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/" {
			http.NotFound(w, r)
			return
		}
		w.Header().Set("Content-Type", "text/plain; charset=utf-8")
		_, _ = w.Write([]byte(strings.TrimSpace(`
Binance local websocket fan-out proxy.

Routes:
  /ws
  /ws/<stream>
  /stream?streams=<stream1>/<stream2>
  /healthz
  /stats

Examples:
  ws://127.0.0.1:8080/ws/btcusdt@trade
  ws://127.0.0.1:8080/stream?streams=btcusdt@aggTrade/btcusdt@depth@100ms
`)))
	})

	srv := &http.Server{
		Addr:    cfg.ListenAddr,
		Handler: mux,
	}

	go func() {
		<-rootCtx.Done()
		shutdownCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		_ = srv.Shutdown(shutdownCtx)
		hub.CloseAllClients()
	}()

	log.Printf("listening on http://%s", cfg.ListenAddr)
	log.Printf("proxying Binance streams from %s", cfg.UpstreamBase)
	if err := srv.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
		log.Fatalf("server error: %v", err)
	}
}

type Hub struct {
	ctx context.Context
	cfg Config

	mu      sync.Mutex
	topics  map[string]*Topic
	clients map[*Client]struct{}
}

type Topic struct {
	name        string
	subscribers map[*Client]struct{}
	cancel      context.CancelFunc
}

type Client struct {
	hub *Hub

	conn *WSConn
	send chan []byte
	done chan struct{}

	closed sync.Once
	leave  sync.Once

	combined bool
}

func NewHub(ctx context.Context, cfg Config) *Hub {
	return &Hub{
		ctx:     ctx,
		cfg:     cfg,
		topics:  make(map[string]*Topic),
		clients: make(map[*Client]struct{}),
	}
}

func (h *Hub) handleStats(w http.ResponseWriter, _ *http.Request) {
	h.mu.Lock()
	streams := make([]string, 0, len(h.topics))
	for name := range h.topics {
		streams = append(streams, name)
	}
	sort.Strings(streams)
	payload := map[string]any{
		"clients": len(h.clients),
		"topics":  len(h.topics),
		"streams": streams,
	}
	h.mu.Unlock()

	w.Header().Set("Content-Type", "application/json; charset=utf-8")
	enc := json.NewEncoder(w)
	enc.SetIndent("", "  ")
	_ = enc.Encode(payload)
}

func (h *Hub) handleWS(w http.ResponseWriter, r *http.Request) {
	var initial []string
	if p := strings.TrimPrefix(r.URL.Path, "/ws/"); p != r.URL.Path && p != "" {
		stream, err := normalizeStream(p)
		if err != nil {
			http.Error(w, err.Error(), http.StatusBadRequest)
			return
		}
		initial = append(initial, stream)
	}
	h.serveClient(w, r, false, initial)
}

func (h *Hub) handleStream(w http.ResponseWriter, r *http.Request) {
	var initial []string
	if raw := strings.TrimSpace(r.URL.Query().Get("streams")); raw != "" {
		for _, part := range strings.Split(raw, "/") {
			stream, err := normalizeStream(part)
			if err != nil {
				http.Error(w, err.Error(), http.StatusBadRequest)
				return
			}
			initial = append(initial, stream)
		}
	}
	h.serveClient(w, r, true, initial)
}

func (h *Hub) serveClient(w http.ResponseWriter, r *http.Request, combined bool, initial []string) {
	conn, err := AcceptWebSocket(w, r, h.cfg.MaxMessageBytes)
	if err != nil {
		if !errors.Is(err, errClosed) {
			log.Printf("websocket accept failed: %v", err)
		}
		return
	}

	client := &Client{
		hub:      h,
		conn:     conn,
		send:     make(chan []byte, h.cfg.ClientBuffer),
		done:     make(chan struct{}),
		combined: combined,
	}
	h.registerClient(client)

	for _, stream := range initial {
		if err := h.Subscribe(client, stream); err != nil {
			log.Printf("initial subscribe failed (%s): %v", stream, err)
			client.cleanup()
			return
		}
	}

	go client.writePump(h.cfg)
	go client.readPump(h.cfg)
}

func (h *Hub) registerClient(c *Client) {
	h.mu.Lock()
	h.clients[c] = struct{}{}
	h.mu.Unlock()
}

func (h *Hub) CloseAllClients() {
	h.mu.Lock()
	clients := make([]*Client, 0, len(h.clients))
	for c := range h.clients {
		clients = append(clients, c)
	}
	h.mu.Unlock()

	for _, c := range clients {
		c.cleanup()
	}
}

func (h *Hub) removeClient(c *Client) {
	h.mu.Lock()
	delete(h.clients, c)
	for name, topic := range h.topics {
		if _, ok := topic.subscribers[c]; ok {
			delete(topic.subscribers, c)
			if len(topic.subscribers) == 0 {
				topic.cancel()
				delete(h.topics, name)
				log.Printf("topic stopped: %s", name)
			}
		}
	}
	h.mu.Unlock()
}

func (h *Hub) Subscribe(c *Client, stream string) error {
	stream, err := normalizeStream(stream)
	if err != nil {
		return err
	}

	h.mu.Lock()
	topic, exists := h.topics[stream]
	if !exists {
		topicCtx, cancel := context.WithCancel(h.ctx)
		topic = &Topic{
			name:        stream,
			subscribers: make(map[*Client]struct{}),
			cancel:      cancel,
		}
		h.topics[stream] = topic
		go h.runUpstreamTopic(topicCtx, stream)
		log.Printf("topic started: %s", stream)
	}
	topic.subscribers[c] = struct{}{}
	h.mu.Unlock()
	return nil
}

func (h *Hub) Unsubscribe(c *Client, stream string) error {
	stream, err := normalizeStream(stream)
	if err != nil {
		return err
	}

	h.mu.Lock()
	defer h.mu.Unlock()

	topic := h.topics[stream]
	if topic == nil {
		return nil
	}
	delete(topic.subscribers, c)
	if len(topic.subscribers) == 0 {
		topic.cancel()
		delete(h.topics, stream)
		log.Printf("topic stopped: %s", stream)
	}
	return nil
}

func (h *Hub) ListSubscriptions(c *Client) []string {
	h.mu.Lock()
	defer h.mu.Unlock()

	out := make([]string, 0)
	for name, topic := range h.topics {
		if _, ok := topic.subscribers[c]; ok {
			out = append(out, name)
		}
	}
	sort.Strings(out)
	return out
}

func (h *Hub) runUpstreamTopic(ctx context.Context, stream string) {
	backoff := h.cfg.ReconnectMin

	for {
		select {
		case <-ctx.Done():
			return
		default:
		}

		upstreamURL, err := buildUpstreamURL(h.cfg.UpstreamBase, stream)
		if err != nil {
			log.Printf("topic %s invalid upstream URL: %v", stream, err)
			return
		}

		conn, err := DialWebSocket(ctx, upstreamURL, h.cfg.MaxMessageBytes)
		if err != nil {
			log.Printf("topic %s dial failed: %v", stream, err)
			if !sleepContext(ctx, backoff) {
				return
			}
			backoff = nextBackoff(backoff, h.cfg.ReconnectMax)
			continue
		}

		log.Printf("topic %s connected upstream", stream)
		backoff = h.cfg.ReconnectMin

		for {
			opcode, payload, err := conn.ReadMessage()
			if err != nil {
				_ = conn.Close()
				if ctx.Err() == nil && !errors.Is(err, io.EOF) && !errors.Is(err, net.ErrClosed) {
					log.Printf("topic %s upstream read error: %v", stream, err)
				}
				break
			}
			if opcode != opText {
				continue
			}
			h.publish(stream, payload)
		}

		if ctx.Err() != nil {
			return
		}
		if !sleepContext(ctx, backoff) {
			return
		}
		backoff = nextBackoff(backoff, h.cfg.ReconnectMax)
	}
}

func (h *Hub) publish(stream string, payload []byte) {
	h.mu.Lock()
	topic := h.topics[stream]
	if topic == nil {
		h.mu.Unlock()
		return
	}

	clients := make([]*Client, 0, len(topic.subscribers))
	combined := make([]bool, 0, len(topic.subscribers))
	for c := range topic.subscribers {
		clients = append(clients, c)
		combined = append(combined, c.combined)
	}
	h.mu.Unlock()

	var wrapped []byte
	for i, c := range clients {
		msg := payload
		if combined[i] {
			if wrapped == nil {
				wrapped = marshalCombined(stream, payload)
			}
			msg = wrapped
		}
		if !c.trySend(msg) {
			log.Printf("dropping slow client subscribed to %s", stream)
			c.cleanup()
		}
	}
}

func (c *Client) cleanup() {
	c.leave.Do(func() {
		c.hub.removeClient(c)
		c.shutdown()
	})
}

func (c *Client) shutdown() {
	c.closed.Do(func() {
		close(c.done)
		_ = c.conn.WriteClose(closeGoingAway, "")
		_ = c.conn.Close()
	})
}

func (c *Client) trySend(msg []byte) bool {
	select {
	case <-c.done:
		return false
	default:
	}

	select {
	case c.send <- msg:
		return true
	default:
		return false
	}
}

func (c *Client) sendJSON(v any) bool {
	b, err := json.Marshal(v)
	if err != nil {
		return false
	}
	return c.trySend(b)
}

func (c *Client) writePump(cfg Config) {
	defer c.cleanup()

	ticker := time.NewTicker(cfg.PingInterval)
	defer ticker.Stop()

	for {
		select {
		case <-c.done:
			return
		case msg := <-c.send:
			if err := c.conn.SetWriteDeadlineFromNow(cfg.WriteTimeout); err != nil {
				return
			}
			if err := c.conn.WriteText(msg); err != nil {
				return
			}
		case <-ticker.C:
			if err := c.conn.SetWriteDeadlineFromNow(cfg.WriteTimeout); err != nil {
				return
			}
			if err := c.conn.WritePing(nil); err != nil {
				return
			}
		}
	}
}

func (c *Client) readPump(cfg Config) {
	defer c.cleanup()

	for {
		if cfg.ReadTimeout > 0 {
			if err := c.conn.SetReadDeadlineFromNow(cfg.ReadTimeout); err != nil {
				return
			}
		}

		opcode, payload, err := c.conn.ReadMessage()
		if err != nil {
			return
		}
		if opcode != opText {
			_ = c.conn.WriteClose(closeUnsupportedData, "only text control messages are supported")
			return
		}

		if err := c.handleCommand(payload); err != nil {
			c.writeError(nil, 2, err.Error())
		}
	}
}

type clientCommand struct {
	Method string          `json:"method"`
	Params json.RawMessage `json:"params,omitempty"`
	ID     json.RawMessage `json:"id,omitempty"`
}

func (c *Client) handleCommand(payload []byte) error {
	var cmd clientCommand
	if err := json.Unmarshal(payload, &cmd); err != nil {
		return fmt.Errorf("invalid JSON: %w", err)
	}

	id := decodeID(cmd.ID)
	switch strings.ToUpper(strings.TrimSpace(cmd.Method)) {
	case "SUBSCRIBE":
		var streams []string
		if err := json.Unmarshal(cmd.Params, &streams); err != nil {
			c.writeError(id, 2, "invalid request: params must be an array of stream names")
			return nil
		}
		for _, stream := range streams {
			if err := c.hub.Subscribe(c, stream); err != nil {
				c.writeError(id, 2, err.Error())
				return nil
			}
		}
		c.writeResult(id, nil)
		return nil

	case "UNSUBSCRIBE":
		var streams []string
		if err := json.Unmarshal(cmd.Params, &streams); err != nil {
			c.writeError(id, 2, "invalid request: params must be an array of stream names")
			return nil
		}
		for _, stream := range streams {
			if err := c.hub.Unsubscribe(c, stream); err != nil {
				c.writeError(id, 2, err.Error())
				return nil
			}
		}
		c.writeResult(id, nil)
		return nil

	case "LIST_SUBSCRIPTIONS":
		c.writeResult(id, c.hub.ListSubscriptions(c))
		return nil

	case "SET_PROPERTY":
		var params []json.RawMessage
		if err := json.Unmarshal(cmd.Params, &params); err != nil || len(params) != 2 {
			c.writeError(id, 2, "invalid request: expected params [\"combined\", <bool>]")
			return nil
		}
		var name string
		if err := json.Unmarshal(params[0], &name); err != nil {
			c.writeError(id, 2, "invalid request: property name must be a string")
			return nil
		}
		if name != "combined" {
			c.writeError(id, 0, "unknown property")
			return nil
		}
		var combined bool
		if err := json.Unmarshal(params[1], &combined); err != nil {
			c.writeError(id, 1, "invalid value type: expected Boolean")
			return nil
		}
		c.hub.mu.Lock()
		c.combined = combined
		c.hub.mu.Unlock()
		c.writeResult(id, nil)
		return nil

	case "GET_PROPERTY":
		var params []json.RawMessage
		if err := json.Unmarshal(cmd.Params, &params); err != nil || len(params) != 1 {
			c.writeError(id, 2, "invalid request: expected params [\"combined\"]")
			return nil
		}
		var name string
		if err := json.Unmarshal(params[0], &name); err != nil {
			c.writeError(id, 2, "invalid request: property name must be a string")
			return nil
		}
		if name != "combined" {
			c.writeError(id, 0, "unknown property")
			return nil
		}
		c.hub.mu.Lock()
		combined := c.combined
		c.hub.mu.Unlock()
		c.writeResult(id, combined)
		return nil

	default:
		c.writeError(id, 2, "invalid request: unknown method")
		return nil
	}
}

func (c *Client) writeResult(id any, result any) {
	if !c.sendJSON(map[string]any{"result": result, "id": id}) {
		c.cleanup()
	}
}

func (c *Client) writeError(id any, code int, msg string) {
	if !c.sendJSON(map[string]any{"code": code, "msg": msg, "id": id}) {
		c.cleanup()
	}
}

func decodeID(raw json.RawMessage) any {
	if len(raw) == 0 {
		return nil
	}
	var out any
	if err := json.Unmarshal(raw, &out); err != nil {
		return nil
	}
	return out
}

func marshalCombined(stream string, raw []byte) []byte {
	b := make([]byte, 0, len(stream)+len(raw)+24)
	b = append(b, '{')
	b = append(b, []byte("\"stream\":\"")...)
	b = append(b, stream...)
	b = append(b, []byte("\",\"data\":")...)
	b = append(b, raw...)
	b = append(b, '}')
	return b
}

func nextBackoff(cur, max time.Duration) time.Duration {
	if cur >= max {
		return max
	}
	next := cur * 2
	if next > max {
		return max
	}
	return next
}

func sleepContext(ctx context.Context, d time.Duration) bool {
	if d <= 0 {
		return ctx.Err() == nil
	}
	t := time.NewTimer(d)
	defer t.Stop()
	select {
	case <-ctx.Done():
		return false
	case <-t.C:
		return true
	}
}

func buildUpstreamURL(base, stream string) (string, error) {
	u, err := url.Parse(base)
	if err != nil {
		return "", err
	}
	if u.Scheme != "ws" && u.Scheme != "wss" {
		return "", fmt.Errorf("upstream base must start with ws:// or wss://")
	}
	u.Path = strings.TrimRight(u.Path, "/") + "/ws/" + stream
	u.RawQuery = ""
	return u.String(), nil
}

func normalizeStream(s string) (string, error) {
	s = strings.TrimSpace(s)
	if s == "" {
		return "", fmt.Errorf("stream name cannot be empty")
	}
	if strings.ContainsRune(s, '/') {
		return "", fmt.Errorf("stream name cannot contain '/'")
	}

	parts := strings.Split(s, "@")
	if len(parts) < 2 || len(parts) > 3 {
		return "", fmt.Errorf("unsupported stream format: %s", s)
	}

	symbol := strings.ToLower(strings.TrimSpace(parts[0]))
	if symbol == "" || !isLowerAlnum(symbol) {
		return "", fmt.Errorf("invalid symbol in stream: %s", s)
	}

	name := strings.ToLower(strings.TrimSpace(parts[1]))
	suffix := ""
	if len(parts) == 3 {
		suffix = strings.ToLower(strings.TrimSpace(parts[2]))
	}

	switch name {
	case "aggtrade":
		if suffix != "" {
			return "", fmt.Errorf("aggTrade does not accept a suffix: %s", s)
		}
		return symbol + "@aggTrade", nil
	case "trade":
		if suffix != "" {
			return "", fmt.Errorf("trade does not accept a suffix: %s", s)
		}
		return symbol + "@trade", nil
	case "depth", "depth5", "depth10", "depth20":
		if suffix == "" {
			return symbol + "@" + name, nil
		}
		if suffix == "100ms" {
			return symbol + "@" + name + "@100ms", nil
		}
		return "", fmt.Errorf("unsupported depth suffix in stream: %s", s)
	default:
		return "", fmt.Errorf("unsupported stream type: %s", s)
	}
}

func isLowerAlnum(s string) bool {
	for _, r := range s {
		if (r < 'a' || r > 'z') && (r < '0' || r > '9') {
			return false
		}
	}
	return true
}

type WSConn struct {
	conn net.Conn
	br   *bufio.Reader

	writeMu         sync.Mutex
	closeOnce       sync.Once
	writeMask       bool
	maxMessageBytes int
}

func AcceptWebSocket(w http.ResponseWriter, r *http.Request, maxMessageBytes int) (*WSConn, error) {
	if r.Method != http.MethodGet {
		http.Error(w, "websocket upgrade requires GET", http.StatusMethodNotAllowed)
		return nil, errClosed
	}
	if !headerContainsToken(r.Header, "Connection", "upgrade") || !strings.EqualFold(strings.TrimSpace(r.Header.Get("Upgrade")), "websocket") {
		http.Error(w, "missing websocket upgrade headers", http.StatusBadRequest)
		return nil, errClosed
	}
	if strings.TrimSpace(r.Header.Get("Sec-WebSocket-Version")) != "13" {
		http.Error(w, "unsupported websocket version", http.StatusBadRequest)
		return nil, errClosed
	}

	key := strings.TrimSpace(r.Header.Get("Sec-WebSocket-Key"))
	if key == "" {
		http.Error(w, "missing Sec-WebSocket-Key", http.StatusBadRequest)
		return nil, errClosed
	}

	hj, ok := w.(http.Hijacker)
	if !ok {
		http.Error(w, "websocket hijacking not supported", http.StatusInternalServerError)
		return nil, errClosed
	}

	netConn, rw, err := hj.Hijack()
	if err != nil {
		return nil, err
	}

	accept := computeAcceptKey(key)
	response := "HTTP/1.1 101 Switching Protocols\r\n" +
		"Upgrade: websocket\r\n" +
		"Connection: Upgrade\r\n" +
		"Sec-WebSocket-Accept: " + accept + "\r\n\r\n"

	if _, err := rw.WriteString(response); err != nil {
		_ = netConn.Close()
		return nil, err
	}
	if err := rw.Flush(); err != nil {
		_ = netConn.Close()
		return nil, err
	}

	return &WSConn{conn: netConn, br: rw.Reader, writeMask: false, maxMessageBytes: maxMessageBytes}, nil
}

func DialWebSocket(ctx context.Context, rawURL string, maxMessageBytes int) (*WSConn, error) {
	u, err := url.Parse(rawURL)
	if err != nil {
		return nil, err
	}
	if u.Scheme != "ws" && u.Scheme != "wss" {
		return nil, fmt.Errorf("unsupported websocket scheme: %s", u.Scheme)
	}

	host := u.Hostname()
	port := u.Port()
	if port == "" {
		switch u.Scheme {
		case "ws":
			port = "80"
		case "wss":
			port = "443"
		}
	}
	address := net.JoinHostPort(host, port)

	d := &net.Dialer{}
	var netConn net.Conn
	switch u.Scheme {
	case "ws":
		netConn, err = d.DialContext(ctx, "tcp", address)
	case "wss":
		netConn, err = tls.DialWithDialer(d, "tcp", address, &tls.Config{ServerName: host, MinVersion: tls.VersionTLS12})
	}
	if err != nil {
		return nil, err
	}

	if deadline, ok := ctx.Deadline(); ok {
		_ = netConn.SetDeadline(deadline)
		defer netConn.SetDeadline(time.Time{})
	}

	key, err := randomBase64(16)
	if err != nil {
		_ = netConn.Close()
		return nil, err
	}

	path := u.RequestURI()
	if path == "" {
		path = "/"
	}

	req := fmt.Sprintf("GET %s HTTP/1.1\r\nHost: %s\r\nUpgrade: websocket\r\nConnection: Upgrade\r\nSec-WebSocket-Version: 13\r\nSec-WebSocket-Key: %s\r\n\r\n", path, u.Host, key)
	if _, err := io.WriteString(netConn, req); err != nil {
		_ = netConn.Close()
		return nil, err
	}

	br := bufio.NewReader(netConn)
	httpReq, _ := http.NewRequestWithContext(ctx, http.MethodGet, rawURL, nil)
	resp, err := http.ReadResponse(br, httpReq)
	if err != nil {
		_ = netConn.Close()
		return nil, err
	}
	defer resp.Body.Close()

	if resp.StatusCode != http.StatusSwitchingProtocols {
		body, _ := io.ReadAll(io.LimitReader(resp.Body, 4096))
		_ = netConn.Close()
		return nil, fmt.Errorf("unexpected websocket status %d: %s", resp.StatusCode, strings.TrimSpace(string(body)))
	}
	if !strings.EqualFold(strings.TrimSpace(resp.Header.Get("Upgrade")), "websocket") {
		_ = netConn.Close()
		return nil, fmt.Errorf("missing Upgrade: websocket in response")
	}
	if !headerContainsToken(resp.Header, "Connection", "upgrade") {
		_ = netConn.Close()
		return nil, fmt.Errorf("missing Connection: Upgrade in response")
	}
	if strings.TrimSpace(resp.Header.Get("Sec-WebSocket-Accept")) != computeAcceptKey(key) {
		_ = netConn.Close()
		return nil, fmt.Errorf("invalid Sec-WebSocket-Accept in response")
	}

	return &WSConn{conn: netConn, br: br, writeMask: true, maxMessageBytes: maxMessageBytes}, nil
}

func computeAcceptKey(clientKey string) string {
	h := sha1.New()
	_, _ = io.WriteString(h, clientKey)
	_, _ = io.WriteString(h, websocketGUID)
	return base64.StdEncoding.EncodeToString(h.Sum(nil))
}

func randomBase64(n int) (string, error) {
	buf := make([]byte, n)
	if _, err := rand.Read(buf); err != nil {
		return "", err
	}
	return base64.StdEncoding.EncodeToString(buf), nil
}

func headerContainsToken(h http.Header, name, token string) bool {
	for _, v := range h.Values(name) {
		for _, part := range strings.Split(v, ",") {
			if strings.EqualFold(strings.TrimSpace(part), token) {
				return true
			}
		}
	}
	return false
}

func (c *WSConn) SetWriteDeadlineFromNow(d time.Duration) error {
	if d <= 0 {
		return c.conn.SetWriteDeadline(time.Time{})
	}
	return c.conn.SetWriteDeadline(time.Now().Add(d))
}

func (c *WSConn) SetReadDeadlineFromNow(d time.Duration) error {
	if d <= 0 {
		return c.conn.SetReadDeadline(time.Time{})
	}
	return c.conn.SetReadDeadline(time.Now().Add(d))
}

func (c *WSConn) ReadMessage() (byte, []byte, error) {
	var fragOpcode byte
	var buf []byte

	for {
		fin, opcode, payload, err := c.readFrame()
		if err != nil {
			return 0, nil, err
		}

		switch opcode {
		case opPing:
			_ = c.WritePong(payload)
			continue
		case opPong:
			continue
		case opClose:
			_ = c.WriteClose(closeNormalClosure, "")
			return 0, nil, io.EOF
		case opText, opBinary:
			if fragOpcode != 0 {
				_ = c.WriteClose(closeProtocolError, "new data frame while fragmented message is open")
				return 0, nil, fmt.Errorf("new data frame while fragmented message is open")
			}
			if fin {
				return opcode, payload, nil
			}
			fragOpcode = opcode
			buf = append(buf[:0], payload...)
			if len(buf) > c.maxMessageBytes {
				_ = c.WriteClose(closeMessageTooBig, "message too large")
				return 0, nil, fmt.Errorf("websocket message exceeds limit")
			}
		case opContinuation:
			if fragOpcode == 0 {
				_ = c.WriteClose(closeProtocolError, "unexpected continuation frame")
				return 0, nil, fmt.Errorf("unexpected continuation frame")
			}
			buf = append(buf, payload...)
			if len(buf) > c.maxMessageBytes {
				_ = c.WriteClose(closeMessageTooBig, "message too large")
				return 0, nil, fmt.Errorf("websocket message exceeds limit")
			}
			if fin {
				out := make([]byte, len(buf))
				copy(out, buf)
				op := fragOpcode
				fragOpcode = 0
				buf = buf[:0]
				return op, out, nil
			}
		default:
			_ = c.WriteClose(closeUnsupportedData, "unsupported opcode")
			return 0, nil, fmt.Errorf("unsupported websocket opcode %d", opcode)
		}
	}
}

func (c *WSConn) readFrame() (fin bool, opcode byte, payload []byte, err error) {
	first, err := c.br.ReadByte()
	if err != nil {
		return false, 0, nil, err
	}
	second, err := c.br.ReadByte()
	if err != nil {
		return false, 0, nil, err
	}

	fin = first&0x80 != 0
	if first&0x70 != 0 {
		return false, 0, nil, fmt.Errorf("reserved bits are not supported")
	}
	opcode = first & 0x0F

	masked := second&0x80 != 0
	plen := uint64(second & 0x7F)
	switch plen {
	case 126:
		var ext [2]byte
		if _, err := io.ReadFull(c.br, ext[:]); err != nil {
			return false, 0, nil, err
		}
		plen = uint64(binary.BigEndian.Uint16(ext[:]))
	case 127:
		var ext [8]byte
		if _, err := io.ReadFull(c.br, ext[:]); err != nil {
			return false, 0, nil, err
		}
		plen = binary.BigEndian.Uint64(ext[:])
		if plen > math.MaxInt64 {
			return false, 0, nil, fmt.Errorf("frame payload too large")
		}
	}

	if opcode >= 0x8 {
		if !fin {
			return false, 0, nil, fmt.Errorf("fragmented control frame")
		}
		if plen > 125 {
			return false, 0, nil, fmt.Errorf("control frame payload too large")
		}
	}
	if plen > uint64(c.maxMessageBytes) {
		return false, 0, nil, fmt.Errorf("frame payload exceeds limit")
	}

	var maskKey [4]byte
	if masked {
		if _, err := io.ReadFull(c.br, maskKey[:]); err != nil {
			return false, 0, nil, err
		}
	}

	payload = make([]byte, int(plen))
	if plen > 0 {
		if _, err := io.ReadFull(c.br, payload); err != nil {
			return false, 0, nil, err
		}
	}
	if masked {
		for i := range payload {
			payload[i] ^= maskKey[i%4]
		}
	}
	return fin, opcode, payload, nil
}

func (c *WSConn) WriteText(payload []byte) error { return c.writeFrame(opText, payload) }
func (c *WSConn) WritePing(payload []byte) error { return c.writeFrame(opPing, payload) }
func (c *WSConn) WritePong(payload []byte) error { return c.writeFrame(opPong, payload) }

func (c *WSConn) WriteClose(code int, reason string) error {
	payload := make([]byte, 2+len(reason))
	binary.BigEndian.PutUint16(payload[:2], uint16(code))
	copy(payload[2:], reason)
	return c.writeFrame(opClose, payload)
}

func (c *WSConn) writeFrame(opcode byte, payload []byte) error {
	c.writeMu.Lock()
	defer c.writeMu.Unlock()

	if len(payload) > c.maxMessageBytes {
		return fmt.Errorf("payload exceeds configured limit")
	}

	var header [14]byte
	n := 0
	header[0] = 0x80 | opcode

	maskBit := byte(0)
	if c.writeMask {
		maskBit = 0x80
	}

	switch l := len(payload); {
	case l < 126:
		header[1] = maskBit | byte(l)
		n = 2
	case l <= math.MaxUint16:
		header[1] = maskBit | 126
		binary.BigEndian.PutUint16(header[2:4], uint16(l))
		n = 4
	default:
		header[1] = maskBit | 127
		binary.BigEndian.PutUint64(header[2:10], uint64(l))
		n = 10
	}

	if c.writeMask {
		var maskKey [4]byte
		if _, err := rand.Read(maskKey[:]); err != nil {
			return err
		}
		copy(header[n:n+4], maskKey[:])
		n += 4

		masked := make([]byte, len(payload))
		copy(masked, payload)
		for i := range masked {
			masked[i] ^= maskKey[i%4]
		}
		if _, err := c.conn.Write(header[:n]); err != nil {
			return err
		}
		if len(masked) == 0 {
			return nil
		}
		_, err := c.conn.Write(masked)
		return err
	}

	if _, err := c.conn.Write(header[:n]); err != nil {
		return err
	}
	if len(payload) == 0 {
		return nil
	}
	_, err := c.conn.Write(payload)
	return err
}

func (c *WSConn) Close() error {
	var err error
	c.closeOnce.Do(func() { err = c.conn.Close() })
	return err
}

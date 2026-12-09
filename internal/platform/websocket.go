package platform

import (
	"encoding/json"
	"log/slog"
	"net/http"
	"os"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/gorilla/websocket"
)

// TopologyMessage is the rich WebSocket broadcast payload describing the
// current state of a single failover group. It is sent to all connected
// /ws/status clients on every poll cycle.
type TopologyMessage struct {
	Namespace    string          `json:"namespace"`
	Group        string          `json:"group"`
	ActiveSite   string          `json:"activeSite"`
	Sites        []TopologySite  `json:"sites"`
	LastFailover *FailoverRecord `json:"lastFailover,omitempty"`
	Alert        string          `json:"alert,omitempty"`
	// WritePause is set while no site is writable because the operator
	// paused writes itself (a maintenance handoff, a planned failover): it
	// names the operation. Alert is empty then.
	WritePause  string `json:"writePause,omitempty"`
	UpdatePhase string `json:"updatePhase,omitempty"`
	PollTime    string `json:"pollTime"`
}

// FailoverRecord is the most recent failover, in the shape of the CR's
// status.lastFailover: when it was recorded (RFC 3339), the site it
// promoted, that site's GTID set at promotion, and the record's sequence.
type FailoverRecord struct {
	Time                  string `json:"time,omitempty"`
	Target                string `json:"target,omitempty"`
	PromotionGtidExecuted string `json:"promotionGtidExecuted,omitempty"`
	Sequence              int64  `json:"sequence,omitempty"`
}

// TopologySite is a single site entry inside a TopologyMessage. Role,
// State and Replication carry the CR values (spec.sites[].role,
// status.sites[].state, status.sites[].replication).
type TopologySite struct {
	Name                      string `json:"name"`
	Role                      string `json:"role,omitempty"`
	State                     string `json:"state"`
	LastSeenTime              string `json:"lastSeenTime,omitempty"`
	Replication               string `json:"replication"`
	SecondsBehindSource       *int64 `json:"secondsBehindSource,omitempty"`
	GtidExecuted              string `json:"gtidExecuted,omitempty"`
	ServerUUID                string `json:"serverUUID,omitempty"`
	RecoveryState             string `json:"recoveryState,omitempty"`
	DivergentGtid             string `json:"divergentGtid,omitempty"`
	DivergentTransactionCount *int64 `json:"divergentTransactionCount,omitempty"`
	LostGtid                  string `json:"lostGtid,omitempty"`
	LostTransactionCount      *int64 `json:"lostTransactionCount,omitempty"`
}

// Hub manages websocket connections and broadcasts state changes.
type Hub struct {
	mu             sync.RWMutex
	clients        map[*wsClient]struct{}
	logger         *slog.Logger
	upgrader       websocket.Upgrader
	allowedOrigins map[string]struct{} // nil unless an explicit allowlist is set
	maxClients     int                 // 0 == unlimited
	// pending counts admitted upgrades that are still in their handshake
	// and not yet in clients. They hold a slot against maxClients so a
	// burst of concurrent handshakes cannot all pass the last free slot.
	// Guarded by mu.
	pending int
}

const (
	wsSendBuffer = 8
	wsWriteWait  = 5 * time.Second
	wsPongWait   = 60 * time.Second
	wsPingPeriod = 54 * time.Second
	// wsMaxReadBytes bounds inbound frames. The server ignores client
	// messages, so this only needs to fit control frames.
	wsMaxReadBytes = 512
)

type wsClient struct {
	hub       *Hub
	conn      *websocket.Conn
	send      chan []byte
	done      chan struct{}
	mu        sync.Mutex
	closed    bool
	closeOnce sync.Once
}

// NewHub builds a Hub and applies the AUDIT H2 hardening:
//
//   - BLOODRAVEN_WS_ALLOWED_ORIGINS (comma-separated) is the Origin
//     header allowlist. Unset means gorilla's same-origin check, which
//     still admits non-browser clients that send no Origin. "*" accepts
//     any origin and must be opted into explicitly.
//   - BLOODRAVEN_WS_MAX_CLIENTS caps the concurrent connection count,
//     counting handshakes still in progress; extra upgrades are rejected
//     with 429. Default 100; 0 means unlimited.
func NewHub(logger *slog.Logger) *Hub {
	h := &Hub{
		clients:    make(map[*wsClient]struct{}),
		logger:     logger,
		maxClients: envInt("BLOODRAVEN_WS_MAX_CLIENTS", 100),
	}
	switch v := strings.TrimSpace(os.Getenv("BLOODRAVEN_WS_ALLOWED_ORIGINS")); v {
	case "":
		// nil CheckOrigin: gorilla's same-origin default.
	case "*":
		h.upgrader.CheckOrigin = func(*http.Request) bool { return true }
	default:
		h.allowedOrigins = make(map[string]struct{})
		for _, o := range strings.Split(v, ",") {
			o = strings.TrimSpace(o)
			if o != "" {
				h.allowedOrigins[o] = struct{}{}
			}
		}
		h.upgrader.CheckOrigin = h.checkOrigin
	}
	return h
}

func (h *Hub) checkOrigin(r *http.Request) bool {
	origin := r.Header.Get("Origin")
	if origin == "" {
		// Non-browser clients typically omit Origin. Accept only when
		// the allowlist is unset (handled above); otherwise reject.
		return false
	}
	_, ok := h.allowedOrigins[origin]
	return ok
}

// HandleWS is the HTTP handler for /ws/status.
//
// Admission is a reservation: the slot is taken before the handshake and
// either becomes the registered client or is released if the upgrade
// fails. The lock is not held across the handshake, so a slow client
// cannot stall Broadcast or disconnects.
func (h *Hub) HandleWS(w http.ResponseWriter, r *http.Request) {
	if !h.reserveSlot() {
		http.Error(w, "too many websocket clients", http.StatusTooManyRequests)
		return
	}
	conn, err := h.upgrader.Upgrade(w, r, nil)
	if err != nil {
		h.mu.Lock()
		h.pending--
		h.mu.Unlock()
		h.logger.Error("websocket upgrade failed", "error", err)
		return
	}

	client := &wsClient{hub: h, conn: conn, send: make(chan []byte, wsSendBuffer), done: make(chan struct{})}
	h.mu.Lock()
	h.pending--
	h.clients[client] = struct{}{}
	h.mu.Unlock()

	h.logger.Info("websocket client connected", "remote", conn.RemoteAddr())

	go client.readPump()
	go client.writePump()
}

// reserveSlot admits one more upgrade if the cap allows it, counting
// handshakes already in flight against the cap.
func (h *Hub) reserveSlot() bool {
	h.mu.Lock()
	defer h.mu.Unlock()
	if h.maxClients > 0 && len(h.clients)+h.pending >= h.maxClients {
		return false
	}
	h.pending++
	return true
}

// Broadcast sends a topology message to all connected clients.
func (h *Hub) Broadcast(msg TopologyMessage) {
	data, err := json.Marshal(msg)
	if err != nil {
		h.logger.Error("marshal ws message", "error", err)
		return
	}

	h.mu.RLock()
	clients := make([]*wsClient, 0, len(h.clients))
	for client := range h.clients {
		clients = append(clients, client)
	}
	h.mu.RUnlock()

	for _, client := range clients {
		if !client.enqueue(data) {
			h.logger.Warn("websocket client too slow; disconnecting", "remote", client.conn.RemoteAddr())
			client.close()
		}
	}
}

func (c *wsClient) enqueue(data []byte) bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.closed {
		return true
	}
	select {
	case c.send <- data:
		return true
	default:
		return false
	}
}

func (c *wsClient) readPump() {
	defer c.close()
	c.conn.SetReadLimit(wsMaxReadBytes)
	_ = c.conn.SetReadDeadline(time.Now().Add(wsPongWait))
	c.conn.SetPongHandler(func(string) error {
		return c.conn.SetReadDeadline(time.Now().Add(wsPongWait))
	})
	for {
		if _, _, err := c.conn.ReadMessage(); err != nil {
			return
		}
	}
}

func (c *wsClient) writePump() {
	ticker := time.NewTicker(wsPingPeriod)
	defer func() {
		ticker.Stop()
		c.close()
	}()
	for {
		select {
		case msg := <-c.send:
			// c.send is never closed — shutdown is driven solely by
			// c.done and the ticker error paths — so there is no
			// channel-closed (!ok) case to handle here. enqueue() guards
			// its non-blocking send with the c.closed flag under c.mu;
			// keeping c.send open is what makes that guard sufficient.
			_ = c.conn.SetWriteDeadline(time.Now().Add(wsWriteWait))
			if err := c.conn.WriteMessage(websocket.TextMessage, msg); err != nil {
				c.hub.logger.Warn("write to ws client failed", "remote", c.conn.RemoteAddr(), "error", err)
				return
			}
		case <-ticker.C:
			_ = c.conn.SetWriteDeadline(time.Now().Add(wsWriteWait))
			if err := c.conn.WriteMessage(websocket.PingMessage, nil); err != nil {
				c.hub.logger.Warn("ping ws client failed", "remote", c.conn.RemoteAddr(), "error", err)
				return
			}
		case <-c.done:
			return
		}
	}
}

func (c *wsClient) close() {
	c.closeOnce.Do(func() {
		c.mu.Lock()
		c.closed = true
		close(c.done)
		c.mu.Unlock()

		c.hub.mu.Lock()
		_, existed := c.hub.clients[c]
		if existed {
			delete(c.hub.clients, c)
		}
		c.hub.mu.Unlock()
		_ = c.conn.Close()
		if existed {
			c.hub.logger.Info("websocket client disconnected", "remote", c.conn.RemoteAddr())
		}
	})
}

// ClientCount returns the number of connected websocket clients.
func (h *Hub) ClientCount() int {
	h.mu.RLock()
	defer h.mu.RUnlock()
	return len(h.clients)
}

func envInt(name string, def int) int {
	v := strings.TrimSpace(os.Getenv(name))
	if v == "" {
		return def
	}
	n, err := strconv.Atoi(v)
	if err != nil || n < 0 {
		return def
	}
	return n
}

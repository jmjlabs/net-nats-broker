package broker

import (
	"bufio"
	"context"
	"crypto/subtle"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/jmjlabs/net-nats-broker/internal/trie"
)

const defaultMaxPayload = 1024 * 1024

// Metrics exports live NATS broker operational telemetry.
type Metrics struct {
	ActiveClients     int64  `json:"active_clients"`
	TotalConnections  uint64 `json:"total_connections"`
	ActiveSubs        int    `json:"active_subs"`
	PublishedMsgs     uint64 `json:"published_msgs"`
	DeliveredMsgs     uint64 `json:"delivered_msgs"`
	PublishedBytes    uint64 `json:"published_bytes"`
	SlowConsumerDrops uint64 `json:"slow_consumer_drops"`
}

// Config configures the NATS Core protocol broker.
type Config struct {
	Addr          string
	ServerID      string
	MaxPayload    int
	MaxConns      int
	SendQueueSize int
	AuthToken     string
	WriteTimeout  time.Duration
	Logger        *slog.Logger
}

type connectOpts struct {
	Verbose   bool   `json:"verbose"`
	Pedantic  bool   `json:"pedantic"`
	Echo      *bool  `json:"echo,omitempty"`
	AuthToken string `json:"auth_token,omitempty"`
	Name      string `json:"name,omitempty"`
}

type subRecord struct {
	sid       string
	subject   string
	queue     string
	maxMsgs   int
	delivered int
}

type clientSession struct {
	id            uint64
	conn          net.Conn
	outCh         chan []byte
	closed        atomic.Bool
	verbose       bool
	noEcho        bool
	authenticated bool
	subs          map[string]*subRecord
}

// Broker implements a concurrent NATS Core text-protocol message broker.
type Broker struct {
	cfg    Config
	ln     net.Listener
	sem    chan struct{}
	logger *slog.Logger

	mu          sync.Mutex
	started     bool
	closing     atomic.Bool
	matcher     *trie.Matcher
	clients     map[uint64]*clientSession
	queueCursor map[string]uint64
	wg          sync.WaitGroup

	nextClientID      atomic.Uint64
	activeClients     atomic.Int64
	totalConnections  atomic.Uint64
	publishedMsgs     atomic.Uint64
	deliveredMsgs     atomic.Uint64
	publishedBytes    atomic.Uint64
	slowConsumerDrops atomic.Uint64
}

// New validates Config and constructs a NATS Core Broker.
func New(cfg Config) (*Broker, error) {
	if cfg.ServerID == "" {
		cfg.ServerID = "JMJLABS-NATS-01"
	}
	if cfg.MaxPayload <= 0 {
		cfg.MaxPayload = defaultMaxPayload
	}
	if cfg.MaxConns <= 0 {
		cfg.MaxConns = 1024
	}
	if cfg.SendQueueSize <= 0 {
		cfg.SendQueueSize = 128
	}
	if cfg.WriteTimeout <= 0 {
		cfg.WriteTimeout = 10 * time.Second
	}
	logger := cfg.Logger
	if logger == nil {
		logger = slog.New(slog.NewTextHandler(io.Discard, nil))
	}

	return &Broker{
		cfg:         cfg,
		sem:         make(chan struct{}, cfg.MaxConns),
		logger:      logger,
		matcher:     trie.New(),
		clients:     make(map[uint64]*clientSession),
		queueCursor: make(map[string]uint64),
	}, nil
}

// Start binds the TCP listener and begins accepting NATS client connections.
func (b *Broker) Start() error {
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.started {
		return errors.New("broker already started")
	}
	if b.cfg.Addr == "" {
		return errors.New("Addr is required")
	}
	ln, err := net.Listen("tcp", b.cfg.Addr)
	if err != nil {
		return err
	}
	b.ln = ln
	b.started = true
	b.wg.Add(1)
	go b.acceptLoop()
	return nil
}

// Addr returns the bound TCP listener address.
func (b *Broker) Addr() string {
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.ln == nil {
		return ""
	}
	return b.ln.Addr().String()
}

// Snapshot returns an atomic telemetry snapshot of the broker.
func (b *Broker) Snapshot() Metrics {
	b.mu.Lock()
	subCount := 0
	for _, cl := range b.clients {
		subCount += len(cl.subs)
	}
	b.mu.Unlock()

	return Metrics{
		ActiveClients:     b.activeClients.Load(),
		TotalConnections:  b.totalConnections.Load(),
		ActiveSubs:        subCount,
		PublishedMsgs:     b.publishedMsgs.Load(),
		DeliveredMsgs:     b.deliveredMsgs.Load(),
		PublishedBytes:    b.publishedBytes.Load(),
		SlowConsumerDrops: b.slowConsumerDrops.Load(),
	}
}

// Shutdown stops accepting connections and drains active sessions until ctx expires.
func (b *Broker) Shutdown(ctx context.Context) error {
	if !b.closing.CompareAndSwap(false, true) {
		return nil
	}
	b.mu.Lock()
	ln := b.ln
	conns := make([]net.Conn, 0, len(b.clients))
	for _, cl := range b.clients {
		conns = append(conns, cl.conn)
	}
	b.mu.Unlock()

	if ln != nil {
		_ = ln.Close()
	}
	for _, c := range conns {
		_ = c.Close()
	}

	done := make(chan struct{})
	go func() {
		b.wg.Wait()
		close(done)
	}()

	select {
	case <-done:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

func (b *Broker) acceptLoop() {
	defer b.wg.Done()
	for {
		conn, err := b.ln.Accept()
		if err != nil {
			if b.closing.Load() || errors.Is(err, net.ErrClosed) {
				return
			}
			continue
		}
		b.wg.Add(1)
		go func(c net.Conn) {
			defer b.wg.Done()
			b.ServeConn(c)
		}(conn)
	}
}

// ServeConn runs a complete NATS Core client session over conn (including net.Pipe).
func (b *Broker) ServeConn(conn net.Conn) {
	select {
	case b.sem <- struct{}{}:
	default:
		_, _ = io.WriteString(conn, "-ERR 'Maximum connections exceeded'\r\n")
		_ = conn.Close()
		return
	}
	defer func() {
		<-b.sem
		_ = conn.Close()
	}()

	cid := b.nextClientID.Add(1)
	sess := &clientSession{
		id:            cid,
		conn:          conn,
		outCh:         make(chan []byte, b.cfg.SendQueueSize),
		verbose:       true,
		authenticated: b.cfg.AuthToken == "",
		subs:          make(map[string]*subRecord),
	}

	b.mu.Lock()
	b.clients[cid] = sess
	b.mu.Unlock()

	b.totalConnections.Add(1)
	b.activeClients.Add(1)

	writerDone := make(chan struct{})
	go func() {
		defer close(writerDone)
		bw := bufio.NewWriterSize(conn, 16384)
		for frame := range sess.outCh {
			_ = conn.SetWriteDeadline(time.Now().Add(b.cfg.WriteTimeout))
			if _, err := bw.Write(frame); err != nil {
				_ = conn.Close()
				return
			}
			// Coalesce any immediately queued frames before syscall flush
			drained := len(sess.outCh)
			for i := 0; i < drained; i++ {
				extra := <-sess.outCh
				_, _ = bw.Write(extra)
			}
			if err := bw.Flush(); err != nil {
				_ = conn.Close()
				return
			}
		}
	}()

	defer func() {
		b.cleanupClient(sess)
		b.activeClients.Add(-1)
		<-writerDone
	}()

	infoJSON, _ := json.Marshal(map[string]any{
		"server_id":     b.cfg.ServerID,
		"version":       "1.0.0",
		"proto":         1,
		"max_payload":   b.cfg.MaxPayload,
		"auth_required": b.cfg.AuthToken != "",
	})
	b.enqueue(sess, []byte("INFO "+string(infoJSON)+"\r\n"))

	br := bufio.NewReaderSize(conn, 32768)
	for {
		line, err := br.ReadString('\n')
		if err != nil {
			return
		}
		trimmed := strings.TrimRight(line, "\r\n")
		if strings.TrimSpace(trimmed) == "" {
			continue
		}
		if !b.dispatchCommand(sess, trimmed, br) {
			return
		}
	}
}

func (b *Broker) cleanupClient(sess *clientSession) {
	if !sess.closed.CompareAndSwap(false, true) {
		return
	}
	b.mu.Lock()
	for sid, rec := range sess.subs {
		b.matcher.Remove(rec.subject, sess.id, sid)
	}
	sess.subs = nil
	delete(b.clients, sess.id)
	close(sess.outCh)
	b.mu.Unlock()
}

func (b *Broker) dispatchCommand(sess *clientSession, line string, br *bufio.Reader) bool {
	verb, rest := splitCmd(line)

	switch verb {
	case "PING":
		b.enqueue(sess, []byte("PONG\r\n"))
		return true

	case "PONG":
		return true

	case "CONNECT":
		var opts connectOpts
		if err := json.Unmarshal([]byte(rest), &opts); err != nil {
			b.enqueue(sess, []byte("-ERR 'Invalid CONNECT JSON'\r\n"))
			return false
		}
		if b.cfg.AuthToken != "" {
			ok := len(opts.AuthToken) == len(b.cfg.AuthToken) &&
				subtle.ConstantTimeCompare([]byte(opts.AuthToken), []byte(b.cfg.AuthToken)) == 1
			if !ok {
				b.enqueue(sess, []byte("-ERR 'Authorization Violation'\r\n"))
				return false
			}
			sess.authenticated = true
		}
		sess.verbose = opts.Verbose
		if opts.Echo != nil && !*opts.Echo {
			sess.noEcho = true
		} else {
			sess.noEcho = false
		}
		if sess.verbose {
			b.enqueue(sess, []byte("+OK\r\n"))
		}
		return true

	case "SUB":
		if !sess.authenticated {
			b.enqueue(sess, []byte("-ERR 'Authorization Violation'\r\n"))
			return false
		}
		fields := strings.Fields(rest)
		var subj, queue, sid string
		switch len(fields) {
		case 2:
			subj, sid = fields[0], fields[1]
		case 3:
			subj, queue, sid = fields[0], fields[1], fields[2]
		default:
			b.enqueue(sess, []byte("-ERR 'Invalid SUB arguments'\r\n"))
			return true
		}
		if err := b.subscribe(sess, subj, queue, sid); err != nil {
			b.enqueue(sess, []byte("-ERR '"+err.Error()+"'\r\n"))
			return true
		}
		if sess.verbose {
			b.enqueue(sess, []byte("+OK\r\n"))
		}
		return true

	case "UNSUB":
		if !sess.authenticated {
			b.enqueue(sess, []byte("-ERR 'Authorization Violation'\r\n"))
			return false
		}
		fields := strings.Fields(rest)
		if len(fields) < 1 || len(fields) > 2 {
			b.enqueue(sess, []byte("-ERR 'Invalid UNSUB arguments'\r\n"))
			return true
		}
		sid := fields[0]
		maxMsgs := 0
		if len(fields) == 2 {
			n, err := strconv.Atoi(fields[1])
			if err != nil || n < 0 {
				b.enqueue(sess, []byte("-ERR 'Invalid UNSUB max_msgs'\r\n"))
				return true
			}
			maxMsgs = n
		}
		b.unsubscribe(sess, sid, maxMsgs)
		if sess.verbose {
			b.enqueue(sess, []byte("+OK\r\n"))
		}
		return true

	case "PUB":
		if !sess.authenticated {
			b.enqueue(sess, []byte("-ERR 'Authorization Violation'\r\n"))
			return false
		}
		fields := strings.Fields(rest)
		var subj, replyTo, sizeStr string
		switch len(fields) {
		case 2:
			subj, sizeStr = fields[0], fields[1]
		case 3:
			subj, replyTo, sizeStr = fields[0], fields[1], fields[2]
		default:
			b.enqueue(sess, []byte("-ERR 'Invalid PUB arguments'\r\n"))
			return true
		}
		nBytes, err := strconv.Atoi(sizeStr)
		if err != nil || nBytes < 0 {
			b.enqueue(sess, []byte("-ERR 'Invalid PUB payload size'\r\n"))
			return false
		}
		if nBytes > b.cfg.MaxPayload {
			b.enqueue(sess, []byte("-ERR 'Maximum Payload Violation'\r\n"))
			return false
		}

		payload := make([]byte, nBytes+2)
		if _, err := io.ReadFull(br, payload); err != nil {
			return false
		}
		if payload[nBytes] != '\r' || payload[nBytes+1] != '\n' {
			b.enqueue(sess, []byte("-ERR 'Malformed PUB payload CRLF'\r\n"))
			return false
		}

		if err := b.publish(sess, subj, replyTo, payload[:nBytes]); err != nil {
			b.enqueue(sess, []byte("-ERR '"+err.Error()+"'\r\n"))
			return true
		}
		if sess.verbose {
			b.enqueue(sess, []byte("+OK\r\n"))
		}
		return true

	default:
		b.enqueue(sess, []byte("-ERR 'Unknown Protocol Operation'\r\n"))
		return true
	}
}

func (b *Broker) subscribe(sess *clientSession, subj, queue, sid string) error {
	b.mu.Lock()
	defer b.mu.Unlock()

	if prev, exists := sess.subs[sid]; exists {
		b.matcher.Remove(prev.subject, sess.id, sid)
	}
	if err := b.matcher.Insert(trie.SubEntry{
		ClientID: sess.id,
		SID:      sid,
		Subject:  subj,
		Queue:    queue,
	}); err != nil {
		return err
	}
	sess.subs[sid] = &subRecord{
		sid:     sid,
		subject: subj,
		queue:   queue,
	}
	return nil
}

func (b *Broker) unsubscribe(sess *clientSession, sid string, maxMsgs int) {
	b.mu.Lock()
	defer b.mu.Unlock()

	rec, ok := sess.subs[sid]
	if !ok {
		return
	}
	if maxMsgs > 0 && rec.delivered < maxMsgs {
		rec.maxMsgs = maxMsgs
		return
	}
	b.matcher.Remove(rec.subject, sess.id, sid)
	delete(sess.subs, sid)
}

type deliveryTarget struct {
	sess *clientSession
	sid  string
}

func (b *Broker) publish(pubSess *clientSession, subj, replyTo string, body []byte) error {
	if _, err := trie.ValidateSubject(subj, false); err != nil {
		return err
	}
	b.publishedMsgs.Add(1)
	b.publishedBytes.Add(uint64(len(body)))

	b.mu.Lock()
	matches, err := b.matcher.Match(subj)
	if err != nil {
		b.mu.Unlock()
		return err
	}

	var targets []deliveryTarget
	queueBuckets := make(map[string][]trie.SubEntry)

	for _, m := range matches {
		if pubSess != nil && pubSess.noEcho && m.ClientID == pubSess.id {
			continue
		}
		if m.Queue != "" {
			queueBuckets[m.Queue] = append(queueBuckets[m.Queue], m)
			continue
		}
		if dst, ok := b.clients[m.ClientID]; ok {
			targets = append(targets, deliveryTarget{sess: dst, sid: m.SID})
		}
	}

	for qName, members := range queueBuckets {
		if len(members) == 0 {
			continue
		}
		cursor := b.queueCursor[qName]
		b.queueCursor[qName] = cursor + 1
		chosen := members[int(cursor%uint64(len(members)))]
		if dst, ok := b.clients[chosen.ClientID]; ok {
			targets = append(targets, deliveryTarget{sess: dst, sid: chosen.SID})
		}
	}

	// Account for auto-UNSUB delivery caps before releasing mutex
	activeDeliveries := targets[:0]
	for _, t := range targets {
		rec, ok := t.sess.subs[t.sid]
		if !ok {
			continue
		}
		rec.delivered++
		activeDeliveries = append(activeDeliveries, t)
		if rec.maxMsgs > 0 && rec.delivered >= rec.maxMsgs {
			b.matcher.Remove(rec.subject, t.sess.id, t.sid)
			delete(t.sess.subs, t.sid)
		}
	}
	b.mu.Unlock()

	for _, d := range activeDeliveries {
		var hdr string
		if replyTo != "" {
			hdr = fmt.Sprintf("MSG %s %s %s %d\r\n", subj, d.sid, replyTo, len(body))
		} else {
			hdr = fmt.Sprintf("MSG %s %s %d\r\n", subj, d.sid, len(body))
		}
		frame := make([]byte, len(hdr)+len(body)+2)
		copy(frame, hdr)
		copy(frame[len(hdr):], body)
		frame[len(hdr)+len(body)] = '\r'
		frame[len(hdr)+len(body)+1] = '\n'

		if b.enqueue(d.sess, frame) {
			b.deliveredMsgs.Add(1)
		}
	}
	return nil
}

func (b *Broker) enqueue(sess *clientSession, frame []byte) bool {
	if sess.closed.Load() {
		return false
	}
	defer func() {
		_ = recover()
	}()
	select {
	case sess.outCh <- frame:
		return true
	default:
		b.slowConsumerDrops.Add(1)
		return false
	}
}

func splitCmd(line string) (string, string) {
	idx := strings.IndexAny(line, " \t")
	if idx < 0 {
		return strings.ToUpper(line), ""
	}
	return strings.ToUpper(line[:idx]), strings.TrimSpace(line[idx+1:])
}

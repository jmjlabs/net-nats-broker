package demo

import (
	"bufio"
	"encoding/json"
	"fmt"
	"io"
	"net"
	"strings"
	"sync"
	"time"

	"github.com/jmjlabs/net-nats-broker/internal/broker"
)

// Request configures a multi-client NATS Core pub/sub & queue-group simulation.
type Request struct {
	PubSubject string `json:"pub_subject"`
	ReplyTo    string `json:"reply_to"`
	Payload    string `json:"payload"`
	BurstCount int    `json:"burst_count"`
}

// Response exposes the INFO banner, per-subscriber wire MSG frames, and broker telemetry.
type Response struct {
	InfoBanner string         `json:"info_banner"`
	Transcript string         `json:"transcript"`
	Metrics    broker.Metrics `json:"metrics"`
}

// Engine drives real broker.Broker sessions over net.Pipe with wildcard and queue-group subscribers.
type Engine struct{}

// NewEngine constructs an interactive NATS Core broker playground.
func NewEngine() *Engine {
	return &Engine{}
}

// DispatchJSON parses WebAssembly JSON commands.
func (e *Engine) DispatchJSON(raw string) string {
	var req Request
	_ = json.Unmarshal([]byte(raw), &req)
	res := e.Execute(req)
	out, _ := json.Marshal(res)
	return string(out)
}

// Execute connects 4 virtual NATS clients (audit.>, orders.*.created queue workers, and publisher) over net.Pipe.
func (e *Engine) Execute(req Request) Response {
	subj := strings.TrimSpace(req.PubSubject)
	if subj == "" {
		subj = "orders.eu.created"
	}
	payload := req.Payload
	if payload == "" {
		payload = `{"order_id":"ord-2026","region":"eu","amount":149}`
	}
	burst := req.BurstCount
	if burst <= 0 {
		burst = 4
	}
	if burst > 16 {
		burst = 16
	}

	brk, _ := broker.New(broker.Config{
		ServerID:   "JMJLABS-NATS-WASM",
		MaxPayload: 65536,
	})

	type peerHandle struct {
		name string
		conn net.Conn
		br   *bufio.Reader
	}

	var infoBanner string
	var logMu sync.Mutex
	var logs []string

	connectPeer := func(name string, subCmd string, listen bool) *peerHandle {
		cSide, sSide := net.Pipe()
		go brk.ServeConn(sSide)

		br := bufio.NewReader(cSide)
		info, _ := br.ReadString('\n')
		if infoBanner == "" {
			infoBanner = strings.TrimSpace(info)
		}
		_, _ = io.WriteString(cSide, `CONNECT {"verbose":false,"echo":false,"name":"`+name+`"}`+"\r\n")
		if subCmd != "" {
			_, _ = io.WriteString(cSide, subCmd+"\r\n")
		}
		_, _ = io.WriteString(cSide, "PING\r\n")
		_, _ = br.ReadString('\n') // await PONG barrier so SUB is registered in trie!

		ph := &peerHandle{name: name, conn: cSide, br: br}
		if listen {
			go func() {
				for {
					hdr, err := br.ReadString('\n')
					if err != nil {
						return
					}
					cleanHdr := strings.TrimRight(hdr, "\r\n")
					if strings.HasPrefix(cleanHdr, "MSG ") {
						bodyLine, _ := br.ReadString('\n')
						cleanBody := strings.TrimRight(bodyLine, "\r\n")
						logMu.Lock()
						logs = append(logs, fmt.Sprintf("[%-14s] <- %s | payload=%s", name, cleanHdr, cleanBody))
						logMu.Unlock()
					}
				}
			}()
		}
		return ph
	}

	audit := connectPeer("audit-tap(>", "SUB > sid-all", true)
	qw1 := connectPeer("worker-1(q)", "SUB orders.*.created billing-q sid-w1", true)
	qw2 := connectPeer("worker-2(q)", "SUB orders.*.created billing-q sid-w2", true)
	euWatch := connectPeer("eu-Analytics", "SUB orders.eu.> sid-eu", true)
	pub := connectPeer("publisher", "", false)

	for i := 1; i <= burst; i++ {
		msgBody := payload
		if burst > 1 {
			msgBody = fmt.Sprintf("%s (seq=%d)", payload, i)
		}
		var pubFrame string
		if strings.TrimSpace(req.ReplyTo) != "" {
			pubFrame = fmt.Sprintf("PUB %s %s %d\r\n%s\r\n", subj, strings.TrimSpace(req.ReplyTo), len(msgBody), msgBody)
		} else {
			pubFrame = fmt.Sprintf("PUB %s %d\r\n%s\r\n", subj, len(msgBody), msgBody)
		}
		_, _ = io.WriteString(pub.conn, pubFrame)
	}
	_, _ = io.WriteString(pub.conn, "PING\r\n")
	_, _ = pub.br.ReadString('\n')

	time.Sleep(20 * time.Millisecond)
	snap := brk.Snapshot()

	for _, p := range []*peerHandle{pub, audit, qw1, qw2, euWatch} {
		_ = p.conn.Close()
	}

	logMu.Lock()
	transcript := strings.Join(logs, "\n")
	logMu.Unlock()

	return Response{
		InfoBanner: infoBanner,
		Transcript: transcript,
		Metrics:    snap,
	}
}

// RunCLI runs a scripted NATS Core wildcard trie fan-out and queue-group load-balancing walkthrough.
func RunCLI(w io.Writer) error {
	eng := NewEngine()
	_, _ = fmt.Fprintln(w, "=== net-nats-broker NATS Core Subject Trie, Wildcards & Queue Groups Demonstration ===")

	res := eng.Execute(Request{
		PubSubject: "orders.eu.created",
		ReplyTo:    "_INBOX.reply42",
		Payload:    `{"order":"ord-901","total":250}`,
		BurstCount: 4,
	})
	_, _ = fmt.Fprintf(w, "\nServer Greeting : %s\n", res.InfoBanner)
	_, _ = fmt.Fprintf(w, "\n--- 4 Publications to 'orders.eu.created' (Fan-Out + 2:2 Queue-Group Split) ---\n%s\n", res.Transcript)
	_, _ = fmt.Fprintf(w, "\nBroker Telemetry: published=%d delivered=%d active_subs=%d\n",
		res.Metrics.PublishedMsgs, res.Metrics.DeliveredMsgs, res.Metrics.ActiveSubs)
	return nil
}

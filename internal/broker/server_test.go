package broker_test

import (
	"bufio"
	"context"
	"fmt"
	"io"
	"net"
	"strings"
	"testing"
	"time"

	"github.com/jmjlabs/net-nats-broker/internal/broker"
	"github.com/jmjlabs/net-nats-broker/internal/trie"
)

func TestWildcardSubjectTrieMatching(t *testing.T) {
	m := trie.New()
	_ = m.Insert(trie.SubEntry{ClientID: 1, SID: "exact", Subject: "orders.eu.created"})
	_ = m.Insert(trie.SubEntry{ClientID: 2, SID: "star", Subject: "orders.*.created"})
	_ = m.Insert(trie.SubEntry{ClientID: 3, SID: "tail", Subject: "orders.>"})

	hits, err := m.Match("orders.eu.created")
	if err != nil || len(hits) != 3 {
		t.Fatalf("expected all 3 subs to match orders.eu.created, got %+v err=%v", hits, err)
	}

	hitsUS, _ := m.Match("orders.us.shipped.v2")
	if len(hitsUS) != 1 || hitsUS[0].SID != "tail" {
		t.Fatalf("expected only tail '>' to match 4-token subject, got %+v", hitsUS)
	}

	// Bare "orders" must NOT match "orders.>"
	hitsBare, _ := m.Match("orders")
	if len(hitsBare) != 0 {
		t.Fatalf("expected 0 matches for bare 'orders', got %+v", hitsBare)
	}
}

func TestLiveTCPWildcardsQueueGroupsAutoUnsubAndNoEcho(t *testing.T) {
	srv, err := broker.New(broker.Config{
		Addr:       "127.0.0.1:0",
		MaxPayload: 4096,
	})
	if err != nil {
		t.Fatalf("broker.New: %v", err)
	}
	if err := srv.Start(); err != nil {
		t.Fatalf("Start: %v", err)
	}
	defer func() {
		ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		defer cancel()
		_ = srv.Shutdown(ctx)
	}()

	dialNATS := func(echo bool) (net.Conn, *bufio.Reader) {
		c, dErr := net.DialTimeout("tcp", srv.Addr(), 2*time.Second)
		if dErr != nil {
			t.Fatalf("dial: %v", dErr)
		}
		t.Cleanup(func() { _ = c.Close() })
		br := bufio.NewReader(c)
		info, _ := br.ReadString('\n')
		if !strings.HasPrefix(info, "INFO ") {
			t.Fatalf("expected INFO greeting, got %q", info)
		}
		_, _ = fmt.Fprintf(c, "CONNECT {\"verbose\":false,\"echo\":%v}\r\nPING\r\n", echo)
		pong, _ := br.ReadString('\n')
		if strings.TrimSpace(pong) != "PONG" {
			t.Fatalf("expected PONG sync, got %q", pong)
		}
		return c, br
	}

	w1Conn, w1BR := dialNATS(true)
	w2Conn, w2BR := dialNATS(true)
	pubConn, pubBR := dialNATS(false) // noEcho = true!

	// w1 & w2 join queue group "workers" on "jobs.*"
	_, _ = io.WriteString(w1Conn, "SUB jobs.* workers q1\r\nPING\r\n")
	_, _ = w1BR.ReadString('\n')
	_, _ = io.WriteString(w2Conn, "SUB jobs.* workers q2\r\nPING\r\n")
	_, _ = w2BR.ReadString('\n')

	// pubConn also subscribes to "jobs.>" with auto-UNSUB=1, plus has echo:false!
	_, _ = io.WriteString(pubConn, "SUB audit.> a1\r\nUNSUB a1 1\r\nPING\r\n")
	_, _ = pubBR.ReadString('\n')

	// Publish 4 messages to jobs.email -> queue group must split 2 and 2 across w1 & w2!
	for i := 0; i < 4; i++ {
		body := fmt.Sprintf("task-%d", i)
		_, _ = fmt.Fprintf(pubConn, "PUB jobs.email %d\r\n%s\r\n", len(body), body)
	}
	_, _ = io.WriteString(pubConn, "PING\r\n")
	_, _ = pubBR.ReadString('\n')

	readCount := func(c net.Conn, br *bufio.Reader) int {
		_, _ = io.WriteString(c, "PING\r\n")
		msgs := 0
		for {
			ln, rErr := br.ReadString('\n')
			if rErr != nil {
				break
			}
			if strings.TrimSpace(ln) == "PONG" {
				break
			}
			if strings.HasPrefix(ln, "MSG ") {
				msgs++
				_, _ = br.ReadString('\n') // consume payload line
			}
		}
		return msgs
	}

	c1 := readCount(w1Conn, w1BR)
	c2 := readCount(w2Conn, w2BR)
	if c1 != 2 || c2 != 2 {
		t.Fatalf("expected 2:2 queue group distribution, got %d and %d", c1, c2)
	}

	// Verify auto-UNSUB after 1 message from w1 -> pubConn on audit.login
	_, _ = io.WriteString(w1Conn, "PUB audit.login 2\r\nok\r\nPUB audit.login 2\r\nok\r\nPING\r\n")
	_, _ = w1BR.ReadString('\n')
	gotAudit := readCount(pubConn, pubBR)
	if gotAudit != 1 {
		t.Fatalf("expected auto-UNSUB after 1 message, got %d", gotAudit)
	}
}

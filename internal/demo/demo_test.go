package demo

import (
	"bytes"
	"encoding/json"
	"strings"
	"testing"
)

func TestNATSBrokerDemoEngine(t *testing.T) {
	eng := NewEngine()
	raw := eng.DispatchJSON(`{"pub_subject":"orders.eu.created","payload":"evt","burst_count":4}`)
	var res Response
	if err := json.Unmarshal([]byte(raw), &res); err != nil {
		t.Fatalf("Unmarshal: %v", err)
	}
	// Each of 4 pubs hits: audit-tap (4) + eu-Analytics (4) + 1 of [worker-1, worker-2] (4) = 12 deliveries!
	if res.Metrics.PublishedMsgs != 4 || res.Metrics.DeliveredMsgs != 12 {
		t.Fatalf("expected 4 pubs -> 12 deliveries, got %+v", res.Metrics)
	}

	var buf bytes.Buffer
	if err := RunCLI(&buf); err != nil {
		t.Fatalf("RunCLI: %v", err)
	}
	if !strings.Contains(buf.String(), "_INBOX.reply42") {
		t.Fatalf("expected reply-to subject in CLI MSG output")
	}
}

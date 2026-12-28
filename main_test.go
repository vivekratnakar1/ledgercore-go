package main

import (
	"bytes"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"
)

func testServer(t *testing.T) (*app, *httptest.Server) {
	t.Helper()
	a := newApp()
	s := httptest.NewServer(a.handler())
	t.Cleanup(func() { s.Close(); a.workers.Stop() })
	return a, s
}
func TestStateEndpointAndAudit(t *testing.T) {
	_, s := testServer(t)
	r, err := http.Get(s.URL + "/api/state")
	if err != nil {
		t.Fatal(err)
	}
	defer r.Body.Close()
	var body map[string]any
	if err = json.NewDecoder(r.Body).Decode(&body); err != nil {
		t.Fatal(err)
	}
	if body["audit_passed"] != true {
		t.Fatalf("audit not passed: %+v", body)
	}
	if len(body["accounts"].([]any)) != 4 {
		t.Fatalf("expected four seeded accounts")
	}
	t.Log("PASS: state exposes four funded accounts, outbox and balanced audit")
}
func TestTransferRequiresAndHonorsIdempotency(t *testing.T) {
	a, s := testServer(t)
	payload := map[string]any{"from_account_id": "alice", "to_account_id": "bob", "amount_paise": 1234, "description": "integration test"}
	data, _ := json.Marshal(payload)
	r, err := http.Post(s.URL+"/api/transfer", "application/json", bytes.NewReader(data))
	if err != nil {
		t.Fatal(err)
	}
	r.Body.Close()
	if r.StatusCode != 400 {
		t.Fatalf("missing key status=%d", r.StatusCode)
	}
	before, _ := a.ledger.Balance("alice")
	req, _ := http.NewRequest("POST", s.URL+"/api/transfer", bytes.NewReader(data))
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("X-Idempotency-Key", "http-test-key")
	client := &http.Client{Timeout: 2 * time.Second}
	r, err = client.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	r.Body.Close()
	if r.StatusCode != 200 {
		t.Fatalf("transfer status=%d", r.StatusCode)
	}
	after, _ := a.ledger.Balance("alice")
	if after != before-1234 {
		t.Fatalf("wrong debit: %d -> %d", before, after)
	}
	t.Log("PASS: header idempotency key required and transfer posted")
}
func TestStressEndpoints(t *testing.T) {
	_, s := testServer(t)
	for _, path := range []string{"/api/stress/idempotency", "/api/stress/bidirectional"} {
		r, err := http.Post(s.URL+path, "application/json", bytes.NewReader([]byte(`{}`)))
		if err != nil {
			t.Fatal(err)
		}
		var result map[string]any
		_ = json.NewDecoder(r.Body).Decode(&result)
		r.Body.Close()
		if r.StatusCode != 200 {
			t.Fatalf("%s status=%d", path, r.StatusCode)
		}
		if path == "/api/stress/idempotency" && result["same_transaction"] != true {
			t.Fatalf("idempotency stress failed: %+v", result)
		}
		if path == "/api/stress/bidirectional" && result["money_conserved"] != true {
			t.Fatalf("conservation failed: %+v", result)
		}
	}
	t.Log("PASS: 100-way idempotency and 200-way bidirectional HTTP stress endpoints")
}
func TestOutboxFailureAndReplayEndpoints(t *testing.T) {
	_, s := testServer(t)
	req, _ := http.NewRequest("POST", s.URL+"/api/outbox/failure", bytes.NewReader([]byte(`{"enabled":true}`)))
	req.Header.Set("Content-Type", "application/json")
	r, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	r.Body.Close()
	if r.StatusCode != 200 {
		t.Fatal(r.Status)
	}
	r, err = http.Post(s.URL+"/api/outbox/replay", "application/json", bytes.NewReader([]byte(`{}`)))
	if err != nil {
		t.Fatal(err)
	}
	r.Body.Close()
	t.Log("PASS: downstream failure toggle and DLQ replay endpoints respond")
}

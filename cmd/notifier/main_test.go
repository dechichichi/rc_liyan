package main

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"testing"
	"time"
)

func TestDeliveryIsIdempotentAndSigned(t *testing.T) {
	received := make(chan *http.Request, 1)
	receiver := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { received <- r; w.WriteHeader(http.StatusNoContent) }))
	defer receiver.Close()
	a, err := newApp(Config{DB: filepath.Join(t.TempDir(), "notify.db"), Destinations: map[string]Destination{"ads": {URL: receiver.URL, Secret: "s3cr3t"}}, Attempts: 3, BaseDelay: time.Millisecond, Client: receiver.Client()})
	if err != nil {
		t.Fatal(err)
	}
	defer a.db.Close()
	payload := json.RawMessage(`{"user_id":"u-1"}`)
	first, created, err := a.enqueue(context.Background(), CreateRequest{Destination: "ads", EventType: "user.registered", Payload: payload}, "signup-1")
	if err != nil || !created {
		t.Fatalf("enqueue: created=%v err=%v", created, err)
	}
	duplicate, created, err := a.enqueue(context.Background(), CreateRequest{Destination: "ads", EventType: "user.registered", Payload: payload}, "signup-1")
	if err != nil || created || duplicate.ID != first.ID {
		t.Fatalf("idempotency failed: %+v %v %v", duplicate, created, err)
	}
	d, err := a.claim(context.Background())
	if err != nil || d == nil {
		t.Fatalf("claim: %v", err)
	}
	a.deliver(context.Background(), d)
	select {
	case request := <-received:
		if request.Header.Get("Idempotency-Key") != "signup-1" || request.Header.Get("X-Signature-256") == "" {
			t.Fatalf("missing delivery headers")
		}
	case <-time.After(time.Second):
		t.Fatal("receiver did not get request")
	}
	var status string
	if err := a.db.QueryRow(`SELECT status FROM deliveries WHERE id=?`, first.ID).Scan(&status); err != nil || status != "delivered" {
		t.Fatalf("status=%q err=%v", status, err)
	}
}

func TestNonRetryable4xxDeadLetters(t *testing.T) {
	receiver := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { w.WriteHeader(http.StatusBadRequest) }))
	defer receiver.Close()
	a, err := newApp(Config{DB: filepath.Join(t.TempDir(), "notify.db"), Destinations: map[string]Destination{"ads": {URL: receiver.URL}}, Attempts: 3, BaseDelay: time.Millisecond, Client: receiver.Client()})
	if err != nil {
		t.Fatal(err)
	}
	defer a.db.Close()
	d, _, err := a.enqueue(context.Background(), CreateRequest{Destination: "ads", EventType: "bad", Payload: json.RawMessage(`{}`)}, "bad-1")
	if err != nil {
		t.Fatal(err)
	}
	claimed, _ := a.claim(context.Background())
	a.deliver(context.Background(), claimed)
	var status string
	if err := a.db.QueryRow(`SELECT status FROM deliveries WHERE id=?`, d.ID).Scan(&status); err != nil || status != "dead_letter" {
		t.Fatalf("status=%q err=%v", status, err)
	}
}

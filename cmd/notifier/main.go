package main

import (
	"context"
	"crypto/hmac"
	"crypto/sha256"
	"database/sql"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"log"
	_ "modernc.org/sqlite"
	"net/http"
	"os"
	"strconv"
	"strings"
	"sync"
	"time"
)

type Destination struct {
	URL    string `json:"url"`
	Secret string `json:"secret"`
}
type Config struct {
	DB           string
	Port         string
	Destinations map[string]Destination
	Attempts     int
	BaseDelay    time.Duration
	Client       *http.Client
}
type Delivery struct {
	ID, Destination, EventType, IdempotencyKey, Status string
	Payload                                            json.RawMessage `json:"payload"`
	Attempts                                           int
	NextAttemptAt                                      time.Time
	LastError                                          sql.NullString
	CreatedAt                                          time.Time
}
type CreateRequest struct {
	Destination    string          `json:"destination"`
	EventType      string          `json:"event_type"`
	Payload        json.RawMessage `json:"payload"`
	IdempotencyKey string          `json:"idempotency_key"`
}

type App struct {
	db   *sql.DB
	cfg  Config
	wake chan struct{}
	wg   sync.WaitGroup
}

func mustConfig() Config {
	var ds map[string]Destination
	if err := json.Unmarshal([]byte(os.Getenv("NOTIFY_DESTINATIONS")), &ds); err != nil || len(ds) == 0 {
		log.Fatal("NOTIFY_DESTINATIONS must be a non-empty JSON object")
	}
	n := 5
	if v := os.Getenv("NOTIFY_MAX_ATTEMPTS"); v != "" {
		n, _ = strconv.Atoi(v)
	}
	return Config{DB: valueOr("NOTIFY_DB_PATH", "notifications.db"), Port: valueOr("PORT", "8080"), Destinations: ds, Attempts: n, BaseDelay: time.Second, Client: &http.Client{Timeout: 5 * time.Second}}
}
func valueOr(k, d string) string {
	if v := os.Getenv(k); v != "" {
		return v
	}
	return d
}
func newApp(cfg Config) (*App, error) {
	db, e := sql.Open("sqlite", cfg.DB)
	if e != nil {
		return nil, e
	}
	db.SetMaxOpenConns(1)
	a := &App{db: db, cfg: cfg, wake: make(chan struct{}, 1)}
	_, e = db.Exec(`PRAGMA journal_mode=WAL; CREATE TABLE IF NOT EXISTS deliveries (id TEXT PRIMARY KEY,destination TEXT NOT NULL,event_type TEXT NOT NULL,payload BLOB NOT NULL,idempotency_key TEXT NOT NULL,status TEXT NOT NULL,attempts INTEGER NOT NULL,next_attempt_at DATETIME NOT NULL,last_error TEXT,created_at DATETIME NOT NULL,updated_at DATETIME NOT NULL,UNIQUE(destination,idempotency_key)); CREATE INDEX IF NOT EXISTS deliveries_due ON deliveries(status,next_attempt_at);`)
	return a, e
}
func (a *App) enqueue(ctx context.Context, r CreateRequest, key string) (Delivery, bool, error) {
	now := time.Now().UTC()
	if !json.Valid(r.Payload) {
		return Delivery{}, false, errors.New("payload must be valid JSON")
	}
	id := newID()
	_, err := a.db.ExecContext(ctx, `INSERT INTO deliveries VALUES(?,?,?,?,?, 'pending',0,?,?,?,?)`, id, r.Destination, r.EventType, []byte(r.Payload), key, now, now, now, now)
	created := err == nil
	if err != nil && !strings.Contains(err.Error(), "UNIQUE") {
		return Delivery{}, false, err
	}
	var d Delivery
	err = a.db.QueryRowContext(ctx, `SELECT id,destination,event_type,payload,idempotency_key,status,attempts,next_attempt_at,last_error,created_at FROM deliveries WHERE destination=? AND idempotency_key=?`, r.Destination, key).Scan(&d.ID, &d.Destination, &d.EventType, &d.Payload, &d.IdempotencyKey, &d.Status, &d.Attempts, &d.NextAttemptAt, &d.LastError, &d.CreatedAt)
	if err == nil && created {
		a.signal()
	}
	return d, created, err
}
func newID() string { return fmt.Sprintf("d-%d", time.Now().UnixNano()) }
func (a *App) signal() {
	select {
	case a.wake <- struct{}{}:
	default:
	}
}
func (a *App) claim(ctx context.Context) (*Delivery, error) {
	tx, e := a.db.BeginTx(ctx, nil)
	if e != nil {
		return nil, e
	}
	defer tx.Rollback()
	var d Delivery
	e = tx.QueryRowContext(ctx, `SELECT id,destination,event_type,payload,idempotency_key,status,attempts,next_attempt_at,last_error,created_at FROM deliveries WHERE status='pending' AND next_attempt_at<=? ORDER BY created_at LIMIT 1`, time.Now().UTC()).Scan(&d.ID, &d.Destination, &d.EventType, &d.Payload, &d.IdempotencyKey, &d.Status, &d.Attempts, &d.NextAttemptAt, &d.LastError, &d.CreatedAt)
	if errors.Is(e, sql.ErrNoRows) {
		return nil, nil
	}
	if e != nil {
		return nil, e
	}
	d.Attempts++
	res, e := tx.ExecContext(ctx, `UPDATE deliveries SET status='in_flight',attempts=?,updated_at=? WHERE id=? AND status='pending'`, d.Attempts, time.Now().UTC(), d.ID)
	if e != nil {
		return nil, e
	}
	n, _ := res.RowsAffected()
	if n != 1 {
		return nil, nil
	}
	return &d, tx.Commit()
}
func (a *App) finish(ctx context.Context, d *Delivery, errText string, retry bool) {
	status := "delivered"
	due := time.Now().UTC()
	if errText != "" {
		if !retry || d.Attempts >= a.cfg.Attempts {
			status = "dead_letter"
		} else {
			status = "pending"
			due = due.Add(a.cfg.BaseDelay * time.Duration(1<<min(d.Attempts-1, 6)))
		}
	}
	_, _ = a.db.ExecContext(ctx, `UPDATE deliveries SET status=?,next_attempt_at=?,last_error=?,updated_at=? WHERE id=?`, status, due, nullIf(errText), time.Now().UTC(), d.ID)
}
func min(a, b int) int {
	if a < b {
		return a
	}
	return b
}
func nullIf(s string) any {
	if s == "" {
		return nil
	}
	return s
}
func (a *App) deliver(ctx context.Context, d *Delivery) {
	dest, ok := a.cfg.Destinations[d.Destination]
	if !ok {
		a.finish(ctx, d, "unknown destination", false)
		return
	}
	body, _ := json.Marshal(map[string]any{"id": d.ID, "type": d.EventType, "data": json.RawMessage(d.Payload), "occurred_at": d.CreatedAt})
	req, e := http.NewRequestWithContext(ctx, http.MethodPost, dest.URL, strings.NewReader(string(body)))
	if e != nil {
		a.finish(ctx, d, e.Error(), true)
		return
	}
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Idempotency-Key", d.IdempotencyKey)
	req.Header.Set("X-Delivery-Id", d.ID)
	if dest.Secret != "" {
		m := hmac.New(sha256.New, []byte(dest.Secret))
		m.Write(body)
		req.Header.Set("X-Signature-256", "sha256="+hex.EncodeToString(m.Sum(nil)))
	}
	resp, e := a.cfg.Client.Do(req)
	if e != nil {
		a.finish(ctx, d, e.Error(), true)
		return
	}
	resp.Body.Close()
	if resp.StatusCode >= 200 && resp.StatusCode < 300 {
		a.finish(ctx, d, "", false)
	} else if resp.StatusCode >= 400 && resp.StatusCode < 500 && resp.StatusCode != 429 {
		a.finish(ctx, d, fmt.Sprintf("non-retryable HTTP %d", resp.StatusCode), false)
	} else {
		a.finish(ctx, d, fmt.Sprintf("HTTP %d", resp.StatusCode), true)
	}
}
func (a *App) worker(ctx context.Context) {
	defer a.wg.Done()
	for {
		d, e := a.claim(ctx)
		if e != nil {
			log.Printf("claim: %v", e)
		} else if d != nil {
			a.deliver(ctx, d)
			continue
		}
		select {
		case <-ctx.Done():
			return
		case <-a.wake:
		case <-time.After(200 * time.Millisecond):
		}
	}
}
func (a *App) handler() http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("GET /healthz", func(w http.ResponseWriter, r *http.Request) { write(w, 200, map[string]string{"status": "ok"}) })
	mux.HandleFunc("POST /v1/notifications", func(w http.ResponseWriter, r *http.Request) {
		var x CreateRequest
		if json.NewDecoder(http.MaxBytesReader(w, r.Body, 1<<20)).Decode(&x) != nil || x.Destination == "" || x.EventType == "" {
			write(w, 400, map[string]string{"error": "destination, event_type and JSON payload are required"})
			return
		}
		if _, ok := a.cfg.Destinations[x.Destination]; !ok {
			write(w, 400, map[string]string{"error": "unknown destination"})
			return
		}
		key := r.Header.Get("Idempotency-Key")
		if key == "" {
			key = x.IdempotencyKey
		}
		if key == "" {
			write(w, 400, map[string]string{"error": "Idempotency-Key is required"})
			return
		}
		d, created, e := a.enqueue(r.Context(), x, key)
		if e != nil {
			write(w, 500, map[string]string{"error": "storage failure"})
			return
		}
		code := http.StatusOK
		if created {
			code = http.StatusAccepted
		}
		write(w, code, map[string]any{"created": created, "delivery": d})
	})
	mux.HandleFunc("GET /v1/notifications/{id}", func(w http.ResponseWriter, r *http.Request) {
		var d Delivery
		e := a.db.QueryRowContext(r.Context(), `SELECT id,destination,event_type,payload,idempotency_key,status,attempts,next_attempt_at,last_error,created_at FROM deliveries WHERE id=?`, r.PathValue("id")).Scan(&d.ID, &d.Destination, &d.EventType, &d.Payload, &d.IdempotencyKey, &d.Status, &d.Attempts, &d.NextAttemptAt, &d.LastError, &d.CreatedAt)
		if errors.Is(e, sql.ErrNoRows) {
			write(w, 404, map[string]string{"error": "not found"})
			return
		}
		if e != nil {
			write(w, 500, map[string]string{"error": "storage failure"})
			return
		}
		write(w, 200, d)
	})
	return mux
}
func write(w http.ResponseWriter, c int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(c)
	_ = json.NewEncoder(w).Encode(v)
}
func main() {
	cfg := mustConfig()
	a, e := newApp(cfg)
	if e != nil {
		log.Fatal(e)
	}
	defer a.db.Close()
	ctx := context.Background()
	for i := 0; i < 4; i++ {
		a.wg.Add(1)
		go a.worker(ctx)
	}
	log.Printf("notifier listening on :%s", cfg.Port)
	log.Fatal(http.ListenAndServe(":"+cfg.Port, a.handler()))
}

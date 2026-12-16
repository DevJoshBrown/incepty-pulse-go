// Package pulse is the zero-dependency client Incepty services use to report runs, errors and metrics to Pulse
// (ingest API v1).
//
// It never hurts the service using it: calls never block on the network, never panic, and drop data rather
// than wait when Pulse is slow or down. Reports are sent in the background; call Flush or Close before the
// process exits. With no Endpoint or Token the client is a no-op, so services run normally without Pulse.
package pulse

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math/rand/v2"
	"net/http"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"
)

// Defaults. Every one can be overridden in Config.
const (
	DefaultTimeout          = 2 * time.Second
	DefaultRetries          = 3
	DefaultFlushInterval    = 10 * time.Second
	DefaultQueueSize        = 256
	DefaultMaxSeries        = 1000
	DefaultActivityInterval = 5 * time.Second
)

// Ingest API v1 limits.
const (
	maxBody       = 64 << 10
	maxPoints     = 250
	maxCounts     = 20
	maxErrors     = 50
	maxMeta       = 20
	maxFields     = 20
	maxLabels     = 3
	maxMessage    = 500
	maxRef        = 200
	maxValue      = 200
	maxLabelValue = 64
	droppedKey    = "pulse_errors_dropped"
	maxRetryAfter = 5 * time.Second
)

// Config configures a Client.
type Config struct {
	// Endpoint is the ingest base URL, for example https://ingest.example.com. Empty disables the client.
	Endpoint string
	// Token is the service's ingest token. Empty disables the client.
	Token string
	// Timeout bounds each HTTP attempt. Default 2s.
	Timeout time.Duration
	// Retries after the first attempt, on network errors, 429 and 5xx. Default 3. Negative means none.
	Retries int
	// FlushInterval is how often metrics are sent. Default 10s.
	FlushInterval time.Duration
	// QueueSize bounds queued run reports and events; more are dropped. Default 256.
	QueueSize int
	// ActivityInterval is how often changed live activity is sent. Default 5s.
	ActivityInterval time.Duration
	// MaxSeries bounds distinct metric series held between flushes; new series beyond it are dropped. Default 1000.
	MaxSeries int
	// HTTPClient overrides the client used to send. Its Timeout is ignored in favour of Timeout.
	HTTPClient *http.Client
	// OnError, if set, is called from a background goroutine when data is dropped or a send fails.
	// The error never contains the token.
	OnError func(error)
}

// Client sends reports to Pulse. The zero value and a nil *Client are valid no-ops.
type Client struct {
	cfg     Config
	enabled bool
	http    *http.Client
	queue   chan request
	metrics *series
	now     func() time.Time
	newID   func() string
	sleep   func(context.Context, time.Duration) bool

	liveMu sync.Mutex
	live   map[*Run]struct{}
	sendMu sync.Mutex

	closed    atomic.Bool
	stop      chan struct{}
	done      chan struct{}
	closeOnce sync.Once
}

// request is one body to send, or (with flushed set) a marker that Flush waits on.
type request struct {
	path    string
	body    []byte
	flushed chan struct{}
}

// New returns a client. It never fails: a missing Endpoint or Token gives a no-op client.
func New(cfg Config) *Client {
	c := &Client{cfg: cfg, now: time.Now, newID: newUUID, sleep: sleepCtx}
	if cfg.Endpoint == "" || cfg.Token == "" {
		return c
	}
	if c.cfg.Timeout <= 0 {
		c.cfg.Timeout = DefaultTimeout
	}
	if c.cfg.Retries == 0 {
		c.cfg.Retries = DefaultRetries
	}
	if c.cfg.Retries < 0 {
		c.cfg.Retries = 0
	}
	if c.cfg.FlushInterval <= 0 {
		c.cfg.FlushInterval = DefaultFlushInterval
	}
	if c.cfg.QueueSize <= 0 {
		c.cfg.QueueSize = DefaultQueueSize
	}
	if c.cfg.ActivityInterval <= 0 {
		c.cfg.ActivityInterval = DefaultActivityInterval
	}
	if c.cfg.MaxSeries <= 0 {
		c.cfg.MaxSeries = DefaultMaxSeries
	}
	c.http = cfg.HTTPClient
	if c.http == nil {
		c.http = &http.Client{}
	}
	c.cfg.Endpoint = strings.TrimRight(cfg.Endpoint, "/")
	c.enabled = true
	c.queue = make(chan request, c.cfg.QueueSize)
	c.metrics = newSeries(c.cfg.MaxSeries)
	c.live = map[*Run]struct{}{}
	c.stop = make(chan struct{})
	c.done = make(chan struct{})
	go c.loop()
	return c
}

// Enabled reports whether the client sends anything.
func (c *Client) Enabled() bool { return c != nil && c.enabled }

func (c *Client) report(err error) {
	if c.cfg.OnError == nil {
		return
	}
	defer func() { _ = recover() }() // a panicking callback must not take the service down
	c.cfg.OnError(err)
}

// enqueue adds a report without blocking. It drops the report if the queue is full or the client is closed.
func (c *Client) enqueue(path string, v any) {
	body, err := json.Marshal(v)
	if err != nil {
		c.report(fmt.Errorf("pulse: encode %s: %w", path, err))
		return
	}
	c.enqueueBody(path, body)
}

func (c *Client) enqueueBody(path string, body []byte) {
	if c.closed.Load() {
		c.report(errors.New("pulse: client closed, report dropped"))
		return
	}
	select {
	case c.queue <- request{path: path, body: body}:
	default:
		c.report(fmt.Errorf("pulse: queue full, %s report dropped", path))
	}
}

func (c *Client) loop() {
	defer close(c.done)
	defer func() {
		if r := recover(); r != nil {
			c.report(fmt.Errorf("pulse: sender stopped: %v", r))
		}
	}()
	t := time.NewTicker(c.cfg.FlushInterval)
	defer t.Stop()
	a := time.NewTicker(c.cfg.ActivityInterval)
	defer a.Stop()
	for {
		select {
		case r := <-c.queue:
			if r.flushed != nil {
				close(r.flushed)
				continue
			}
			c.send(context.Background(), r)
		case <-t.C:
			c.sendMetrics(context.Background())
		case <-a.C:
			c.sendActivity(context.Background())
		case <-c.stop:
			return
		}
	}
}

// Flush sends the latest live activity, all metrics collected so far and every report queued before the call, waiting until done or
// ctx ends. Reports are sent in order, so a marker queued behind them tells Flush when they are out.
func (c *Client) Flush(ctx context.Context) error {
	if !c.Enabled() || c.closed.Load() {
		return nil
	}
	c.sendActivity(ctx)
	c.sendMetrics(ctx)
	flushed := make(chan struct{})
	select {
	case c.queue <- request{flushed: flushed}:
	case <-ctx.Done():
		return ctx.Err()
	}
	select {
	case <-flushed:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

// Close flushes and stops the background sender. Reports made after Close are dropped.
func (c *Client) Close(ctx context.Context) error {
	if !c.Enabled() {
		return nil
	}
	err := c.Flush(ctx)
	c.closeOnce.Do(func() {
		c.closed.Store(true)
		close(c.stop)
	})
	select {
	case <-c.done:
	case <-ctx.Done():
		if err == nil {
			err = ctx.Err()
		}
	}
	return err
}

// send posts one body with retries and backoff. Retries happen on network errors, 429 and 5xx only.
func (c *Client) send(ctx context.Context, r request) {
	var last error
	for attempt := 0; attempt <= c.cfg.Retries; attempt++ {
		wait, retry, err := c.post(ctx, r)
		if err == nil {
			return
		}
		last = err
		if !retry || attempt == c.cfg.Retries {
			break
		}
		if wait == 0 {
			wait = backoff(attempt)
		}
		if !c.sleep(ctx, wait) {
			break
		}
	}
	c.report(fmt.Errorf("pulse: %s dropped: %w", r.path, last))
}

func (c *Client) post(ctx context.Context, r request) (time.Duration, bool, error) {
	ctx, cancel := context.WithTimeout(ctx, c.cfg.Timeout)
	defer cancel()
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, c.cfg.Endpoint+r.path, bytes.NewReader(r.body))
	if err != nil {
		return 0, false, errors.New("bad endpoint")
	}
	req.Header.Set("Authorization", "Bearer "+c.cfg.Token)
	req.Header.Set("Content-Type", "application/json")
	resp, err := c.http.Do(req)
	if err != nil {
		var ue interface{ Unwrap() error }
		if errors.As(err, &ue) && ue.Unwrap() != nil {
			err = ue.Unwrap() // drop the URL; the token is never in it, but keep errors short
		}
		return 0, true, err
	}
	defer func() { _ = resp.Body.Close() }()
	var e struct {
		Error string `json:"error"`
	}
	raw, _ := io.ReadAll(io.LimitReader(resp.Body, 4<<10))
	if resp.StatusCode == http.StatusAccepted || resp.StatusCode/100 == 2 {
		return 0, false, nil
	}
	_ = json.Unmarshal(raw, &e)
	err = fmt.Errorf("status %d %s", resp.StatusCode, e.Error)
	switch {
	case resp.StatusCode == http.StatusTooManyRequests:
		return retryAfter(resp.Header.Get("Retry-After")), true, err
	case resp.StatusCode >= 500:
		return 0, true, err
	}
	return 0, false, err
}

func backoff(attempt int) time.Duration {
	base := 250 * time.Millisecond << attempt
	return base + time.Duration(rand.Int64N(int64(base/2))) // #nosec G404 -- jitter, not security
}

func retryAfter(h string) time.Duration {
	secs, err := strconv.Atoi(strings.TrimSpace(h))
	if err != nil || secs <= 0 {
		return 0
	}
	return min(time.Duration(secs)*time.Second, maxRetryAfter)
}

func sleepCtx(ctx context.Context, d time.Duration) bool {
	t := time.NewTimer(d)
	defer t.Stop()
	select {
	case <-t.C:
		return true
	case <-ctx.Done():
		return false
	}
}

// Level is an event's level.
type Level string

// Event levels. Critical pages immediately.
const (
	LevelWarning  Level = "warning"
	LevelError    Level = "error"
	LevelCritical Level = "critical"
)

// Field is a key/value attached to an event.
type Field struct{ Key, Value string }

// F builds a Field.
func F(key, value string) Field { return Field{key, value} }

// Error reports something that went wrong now, without waiting for the end of the run. It never blocks.
// ctx carries no cancellation: delivery happens in the background.
func (c *Client) Error(_ context.Context, level Level, code, message string, fields ...Field) {
	if !c.Enabled() {
		return
	}
	ev := map[string]any{
		"level":       string(level),
		"code":        code,
		"message":     truncate(message, maxMessage),
		"occurred_at": c.now().UTC().Format(time.RFC3339),
	}
	var f map[string]string
	for _, fl := range fields {
		if fl.Key == "job" {
			ev["job"] = fl.Value
			continue
		}
		if f == nil {
			f = map[string]string{}
		}
		if len(f) < maxFields || f[fl.Key] != "" {
			f[fl.Key] = truncate(fl.Value, maxValue)
		}
	}
	if f != nil {
		ev["fields"] = f
	}
	c.enqueue("/v1/events", ev)
}

func truncate(s string, n int) string {
	r := []rune(s)
	if len(r) <= n {
		return s
	}
	return string(r[:n])
}

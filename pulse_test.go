package pulse

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"flag"
	"io"
	"math"
	"net/http"
	"net/http/httptest"
	"os"
	"regexp"
	"strings"
	"sync"
	"testing"
	"time"
)

var update = flag.Bool("update", false, "rewrite the golden contract files in testdata")

var t0 = time.Date(2026, 11, 23, 2, 0, 0, 0, time.UTC)

const token = "fake-token-0000000000"

// ingest is a fake Pulse ingest endpoint that checks the request contract and records bodies.
type ingest struct {
	t      *testing.T
	mu     sync.Mutex
	bodies map[string][][]byte
	status []int // served in order, then 202
	hits   int
	hold   chan struct{}
}

func newIngest(t *testing.T) (*ingest, *httptest.Server) {
	in := &ingest{t: t, bodies: map[string][][]byte{}}
	srv := httptest.NewServer(in)
	t.Cleanup(srv.Close)
	return in, srv
}

func (in *ingest) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	if in.hold != nil {
		<-in.hold
	}
	if r.Method != http.MethodPost || r.Header.Get("Authorization") != "Bearer "+token || r.Header.Get("Content-Type") != "application/json" {
		in.t.Errorf("bad request: %s %s %v", r.Method, r.URL.Path, r.Header)
	}
	b, _ := io.ReadAll(r.Body)
	if len(b) > maxBody {
		in.t.Errorf("body %d bytes over the limit", len(b))
	}
	in.mu.Lock()
	in.hits++
	status := http.StatusAccepted
	if len(in.status) > 0 {
		status, in.status = in.status[0], in.status[1:]
	}
	if status == http.StatusAccepted {
		in.bodies[r.URL.Path] = append(in.bodies[r.URL.Path], b)
	}
	in.mu.Unlock()
	if status == http.StatusTooManyRequests {
		w.Header().Set("Retry-After", "1")
	}
	w.WriteHeader(status)
	_, _ = io.WriteString(w, `{"error":"x"}`)
}

func (in *ingest) got(path string) [][]byte {
	in.mu.Lock()
	defer in.mu.Unlock()
	return in.bodies[path]
}

type errLog struct {
	mu   sync.Mutex
	errs []string
}

func (e *errLog) add(err error) {
	e.mu.Lock()
	defer e.mu.Unlock()
	e.errs = append(e.errs, err.Error())
}

func (e *errLog) all() string {
	e.mu.Lock()
	defer e.mu.Unlock()
	return strings.Join(e.errs, "\n")
}

func client(t *testing.T, srv *httptest.Server, mod ...func(*Config)) (*Client, *errLog, *[]time.Duration) {
	t.Helper()
	el := &errLog{}
	cfg := Config{Endpoint: srv.URL + "/", Token: token, FlushInterval: time.Hour, OnError: el.add, HTTPClient: srv.Client()}
	for _, m := range mod {
		m(&cfg)
	}
	c := New(cfg)
	var mu sync.Mutex
	sleeps := &[]time.Duration{}
	clock := t0
	c.now = func() time.Time { mu.Lock(); defer mu.Unlock(); clock = clock.Add(24 * time.Second); return clock }
	c.newID = func() string { return "8f0c2a7e-6b1d-4c7a-9b1e-3f2d6c1a9e44" }
	c.sleep = func(_ context.Context, d time.Duration) bool {
		mu.Lock()
		defer mu.Unlock()
		*sleeps = append(*sleeps, d)
		return true
	}
	t.Cleanup(func() { _ = c.Close(context.Background()) })
	return c, el, sleeps
}

func flush(t *testing.T, c *Client) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if err := c.Flush(ctx); err != nil {
		t.Fatal(err)
	}
}

func golden(t *testing.T, name string, got []byte) {
	t.Helper()
	var pretty bytes.Buffer
	if err := json.Indent(&pretty, got, "", "  "); err != nil {
		t.Fatal(err)
	}
	pretty.WriteByte('\n')
	path := "testdata/" + name
	if *update {
		if err := os.WriteFile(path, pretty.Bytes(), 0o600); err != nil {
			t.Fatal(err)
		}
	}
	want, err := os.ReadFile(path) // #nosec G304 -- fixed test path
	if err != nil {
		t.Fatalf("%v (run go test -update to create it)", err)
	}
	if !bytes.Equal(pretty.Bytes(), want) {
		t.Errorf("%s changed:\n%s\nwant:\n%s", name, pretty.Bytes(), want)
	}
}

func TestRunReportMatchesContract(t *testing.T) {
	in, srv := newIngest(t)
	c, el, _ := client(t, srv)
	run := c.StartRun("reconcile")
	run.Step("Reconciling new orders")
	run.Count("upserted", 10)
	run.Count("upserted", 2)
	run.Count("noop", 930)
	run.Count("error", 2)
	run.RunError("cuseum_401", "token refresh failed", "contact 10234")
	run.Meta("dry_run", "false")
	run.Finish(context.Background(), StatusPartial)
	run.Finish(context.Background(), StatusFailed) // ignored
	run.Count("late", 1)                           // ignored
	flush(t, c)
	got := in.got("/v1/runs")
	if len(got) != 1 {
		t.Fatalf("%d run reports", len(got))
	}
	golden(t, "pulse_go_run.json", got[0])
	if el.all() != "" {
		t.Errorf("errors: %s", el.all())
	}
}

func TestEventMatchesContract(t *testing.T) {
	in, srv := newIngest(t)
	c, _, _ := client(t, srv)
	c.Error(context.Background(), LevelError, "hubspot_429", "rate limited after 3 retries", F("job", "poll"), F("endpoint", "crm/v3/objects/contacts/search"))
	flush(t, c)
	got := in.got("/v1/events")
	if len(got) != 1 {
		t.Fatalf("%d events", len(got))
	}
	golden(t, "pulse_go_event.json", got[0])
}

func TestEventLimits(t *testing.T) {
	in, srv := newIngest(t)
	c, _, _ := client(t, srv)
	var fields []Field
	for i := 0; i < 25; i++ {
		fields = append(fields, F(strings.Repeat("k", i+1), strings.Repeat("v", 300)))
	}
	c.Error(context.Background(), LevelCritical, "x", strings.Repeat("é", 600), fields...)
	c.Error(context.Background(), LevelWarning, "y", "no fields")
	flush(t, c)
	var ev struct {
		Message string
		Fields  map[string]string
		Job     *string
	}
	_ = json.Unmarshal(in.got("/v1/events")[0], &ev)
	if len([]rune(ev.Message)) != maxMessage || len(ev.Fields) != maxFields || len(ev.Fields["k"]) != maxValue || ev.Job != nil {
		t.Fatalf("event: msg %d fields %d", len([]rune(ev.Message)), len(ev.Fields))
	}
	if strings.Contains(string(in.got("/v1/events")[1]), `"fields":`) {
		t.Error("empty fields sent")
	}
}

func TestRunLimits(t *testing.T) {
	in, srv := newIngest(t)
	c, _, _ := client(t, srv)
	run := c.StartRun("poll")
	for i := 0; i < 25; i++ {
		run.Count(strings.Repeat("c", i+1), 1)
		run.Meta(strings.Repeat("m", i+1), strings.Repeat("v", 300))
	}
	run.Count("c", 4) // existing key still counts
	for i := 0; i < 60; i++ {
		run.RunError("e", strings.Repeat("x", 600), strings.Repeat("r", 300))
	}
	run.Finish(context.Background(), StatusFailed)
	flush(t, c)
	var rep struct {
		Counts map[string]int64
		Errors []runError
		Meta   map[string]string
	}
	_ = json.Unmarshal(in.got("/v1/runs")[0], &rep)
	if len(rep.Counts) != maxCounts || rep.Counts["c"] != 5 || len(rep.Errors) != maxErrors || len(rep.Errors[0].Message) != maxMessage ||
		len(rep.Errors[0].Ref) != maxRef || len(rep.Meta) != maxMeta || rep.Meta[droppedKey] != "10" || len(rep.Meta["m"]) != maxValue {
		t.Fatalf("counts %d errors %d meta %d dropped %q", len(rep.Counts), len(rep.Errors), len(rep.Meta), rep.Meta[droppedKey])
	}
}

func TestRunBodyTrimmedToLimit(t *testing.T) {
	in, srv := newIngest(t)
	c, _, _ := client(t, srv)
	run := c.StartRun("poll")
	for i := 0; i < 50; i++ {
		run.RunError("e", strings.Repeat("語", 500), strings.Repeat("語", 200)) // 3 bytes per rune: ~105 KB
	}
	run.Finish(context.Background(), StatusFailed)
	flush(t, c)
	b := in.got("/v1/runs")[0]
	var rep struct {
		Errors []runError
		Meta   map[string]string
	}
	_ = json.Unmarshal(b, &rep)
	if len(b) > maxBody || len(rep.Errors) == 0 || rep.Meta[droppedKey] != itoa(50-len(rep.Errors)) {
		t.Fatalf("%d bytes, %d errors, dropped %q", len(b), len(rep.Errors), rep.Meta[droppedKey])
	}
}

func itoa(n int) string { b, _ := json.Marshal(n); return string(b) }

func TestMetrics(t *testing.T) {
	in, srv := newIngest(t)
	c, el, _ := client(t, srv, func(cfg *Config) { cfg.MaxSeries = 300 })
	c.Gauge("queue_depth", 4, L("job", "poll"))
	c.Gauge("queue_depth", 7, L("job", "poll"))
	c.Counter("records_synced", 2, L("job", "poll"), L("kind", "contact"))
	c.Counter("records_synced", 3, L("kind", "contact"), L("job", "poll"))
	c.Gauge("bad", math.NaN())
	c.Gauge("bad", math.Inf(1))
	c.Gauge("too_many", 1, L("a", "1"), L("b", "2"), L("c", "3"))
	c.Gauge("long_label", 1, L("job", strings.Repeat("j", 100)))
	flush(t, c)
	var body struct{ Points []point }
	_ = json.Unmarshal(in.got("/v1/metrics")[0], &body)
	want := map[string]float64{"queue_depth": 7, "records_synced": 5, "long_label": 1}
	if len(body.Points) != len(want) {
		t.Fatalf("points = %+v", body.Points)
	}
	for _, p := range body.Points {
		if want[p.Name] != p.Value {
			t.Errorf("%s = %v", p.Name, p.Value)
		}
		if p.Name == "long_label" && len(p.Labels["job"]) != maxLabelValue {
			t.Errorf("label not truncated")
		}
	}
	if !strings.Contains(el.all(), "must be finite") || !strings.Contains(el.all(), "at most 3 labels") {
		t.Errorf("errors = %s", el.all())
	}

	// Batches of 250, then nothing left; the series cap drops new series.
	for i := 0; i < 310; i++ {
		c.Counter("m", 1, L("job", itoa(i)))
	}
	flush(t, c)
	if n := len(in.got("/v1/metrics")); n != 3 {
		t.Fatalf("%d metric requests", n)
	}
	if !strings.Contains(el.all(), "10 metric updates dropped") {
		t.Errorf("errors = %s", el.all())
	}
	flush(t, c)
	if n := len(in.got("/v1/metrics")); n != 3 {
		t.Fatal("empty flush sent metrics")
	}
}

func TestMetricsSentOnInterval(t *testing.T) {
	in, srv := newIngest(t)
	c, _, _ := client(t, srv, func(cfg *Config) { cfg.FlushInterval = 20 * time.Millisecond })
	c.Counter("x", 1)
	deadline := time.Now().Add(3 * time.Second)
	for len(in.got("/v1/metrics")) == 0 {
		if time.Now().After(deadline) {
			t.Fatal("metrics never sent")
		}
		time.Sleep(10 * time.Millisecond)
	}
}

func TestRetries(t *testing.T) {
	tests := []struct {
		name     string
		status   []int
		hits     int
		sent     bool
		sleeps   []time.Duration
		errMatch string
	}{
		{"5xx then ok", []int{503, 500}, 3, true, nil, ""},
		{"429 honours Retry-After", []int{429}, 2, true, []time.Duration{time.Second}, ""},
		{"400 is not retried", []int{400}, 1, false, nil, "status 400"},
		{"401 is not retried", []int{401}, 1, false, nil, "status 401"},
		{"gives up after 3 retries", []int{503, 503, 503, 503, 503}, 4, false, nil, "status 503"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			in, srv := newIngest(t)
			in.status = tt.status
			c, el, sleeps := client(t, srv)
			c.Error(context.Background(), LevelError, "x", "m")
			flush(t, c)
			in.mu.Lock()
			hits := in.hits
			in.mu.Unlock()
			if hits != tt.hits || (len(in.got("/v1/events")) == 1) != tt.sent {
				t.Fatalf("hits %d sent %v", hits, len(in.got("/v1/events")))
			}
			if tt.sleeps != nil && (len(*sleeps) != len(tt.sleeps) || (*sleeps)[0] != tt.sleeps[0]) {
				t.Errorf("sleeps = %v", *sleeps)
			}
			if tt.errMatch != "" && !strings.Contains(el.all(), tt.errMatch) {
				t.Errorf("errors = %q", el.all())
			}
			if strings.Contains(el.all(), token) {
				t.Error("token leaked into an error")
			}
		})
	}
}

func TestNetworkErrorsRetryAndHideToken(t *testing.T) {
	_, srv := newIngest(t)
	c, el, sleeps := client(t, srv, func(cfg *Config) { cfg.Retries = 2 })
	srv.Close()
	c.Error(context.Background(), LevelError, "x", "m")
	flush(t, c)
	if len(*sleeps) != 2 || !strings.Contains(el.all(), "dropped") || strings.Contains(el.all(), token) {
		t.Fatalf("sleeps %v errors %q", *sleeps, el.all())
	}
}

func TestTimeoutBoundsEachAttempt(t *testing.T) {
	in, srv := newIngest(t)
	in.hold = make(chan struct{})
	defer close(in.hold)
	c, el, _ := client(t, srv, func(cfg *Config) { cfg.Timeout = 50 * time.Millisecond; cfg.Retries = -1 })
	start := time.Now()
	c.Error(context.Background(), LevelError, "x", "m")
	flush(t, c)
	if d := time.Since(start); d > 2*time.Second || !strings.Contains(el.all(), "deadline exceeded") {
		t.Fatalf("took %v, errors %q", d, el.all())
	}
}

func TestQueueFullDropsWithoutBlocking(t *testing.T) {
	in, srv := newIngest(t)
	in.hold = make(chan struct{})
	c, el, _ := client(t, srv, func(cfg *Config) { cfg.QueueSize = 1 })
	start := time.Now()
	for i := 0; i < 10; i++ {
		c.Error(context.Background(), LevelError, "x", "m")
	}
	if time.Since(start) > 100*time.Millisecond {
		t.Fatal("reporting blocked")
	}
	if !strings.Contains(el.all(), "queue full") {
		t.Fatalf("errors = %q", el.all())
	}
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Millisecond)
	defer cancel()
	if err := c.Flush(ctx); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("flush err = %v", err)
	}
	close(in.hold)
}

func TestCloseStopsAndDrops(t *testing.T) {
	in, srv := newIngest(t)
	c, el, _ := client(t, srv)
	c.Error(context.Background(), LevelError, "x", "m")
	if err := c.Close(context.Background()); err != nil {
		t.Fatal(err)
	}
	if len(in.got("/v1/events")) != 1 {
		t.Fatal("close did not flush")
	}
	c.Error(context.Background(), LevelError, "x", "after close")
	if !strings.Contains(el.all(), "client closed") {
		t.Fatalf("errors = %q", el.all())
	}
	if err := c.Flush(context.Background()); err != nil {
		t.Fatal(err)
	}
	if err := c.Close(context.Background()); err != nil {
		t.Fatal(err)
	}
}

func TestCloseRespectsContext(t *testing.T) {
	in, srv := newIngest(t)
	in.hold = make(chan struct{})
	defer close(in.hold)
	c, _, _ := client(t, srv)
	c.Error(context.Background(), LevelError, "x", "m")
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Millisecond)
	defer cancel()
	if err := c.Close(ctx); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("close err = %v", err)
	}
}

func TestNoopClient(t *testing.T) {
	for _, c := range []*Client{nil, New(Config{}), New(Config{Endpoint: "https://x"}), New(Config{Token: "t"})} {
		if c.Enabled() {
			t.Fatal("should be disabled")
		}
		run := c.StartRun("poll")
		run.Count("a", 1)
		run.RunError("e", "m", "r")
		run.Meta("k", "v")
		run.Finish(context.Background(), StatusSuccess)
		c.Error(context.Background(), LevelCritical, "x", "m")
		c.Gauge("g", 1)
		c.Counter("c", 1)
		if c.Flush(context.Background()) != nil || c.Close(context.Background()) != nil {
			t.Fatal("no-op flush/close errored")
		}
	}
}

func TestOnErrorPanicIsContained(t *testing.T) {
	_, srv := newIngest(t)
	c := New(Config{Endpoint: srv.URL, Token: token, OnError: func(error) { panic("callback bug") }, QueueSize: 1, HTTPClient: srv.Client()})
	defer func() { _ = c.Close(context.Background()) }()
	c.Gauge("nan", math.NaN()) // reports synchronously in the caller
}

func TestBadEndpoint(t *testing.T) {
	el := &errLog{}
	c := New(Config{Endpoint: "://bad", Token: token, OnError: el.add, Retries: -1})
	c.Error(context.Background(), LevelError, "x", "m")
	_ = c.Close(context.Background())
	if !strings.Contains(el.all(), "bad endpoint") {
		t.Fatalf("errors = %q", el.all())
	}
}

func TestConcurrentUse(t *testing.T) {
	in, srv := newIngest(t)
	c, _, _ := client(t, srv)
	run := c.StartRun("poll")
	var wg sync.WaitGroup
	for i := 0; i < 20; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for j := 0; j < 50; j++ {
				run.Count("upserted", 1)
				c.Counter("records", 1)
				if j == 0 {
					run.RunError("e", "m", "r")
					run.Meta("k", "v")
				}
			}
		}()
	}
	wg.Wait()
	run.Finish(context.Background(), StatusSuccess)
	flush(t, c)
	var rep struct{ Counts map[string]int64 }
	_ = json.Unmarshal(in.got("/v1/runs")[0], &rep)
	if rep.Counts["upserted"] != 1000 {
		t.Fatalf("upserted = %d", rep.Counts["upserted"])
	}
}

func TestHelpers(t *testing.T) {
	a, b := newUUID(), newUUID()
	if !regexp.MustCompile(`^[0-9a-f]{8}-[0-9a-f]{4}-4[0-9a-f]{3}-[89ab][0-9a-f]{3}-[0-9a-f]{12}$`).MatchString(a) || a == b {
		t.Error("uuid")
	}
	for attempt := 0; attempt < 3; attempt++ {
		base := 250 * time.Millisecond << attempt
		if d := backoff(attempt); d < base || d >= base*3/2 {
			t.Errorf("backoff(%d) = %v", attempt, d)
		}
	}
	for in, want := range map[string]time.Duration{"": 0, "x": 0, "-1": 0, "2": 2 * time.Second, "60": maxRetryAfter} {
		if got := retryAfter(in); got != want {
			t.Errorf("retryAfter(%q) = %v", in, got)
		}
	}
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if sleepCtx(ctx, time.Hour) || !sleepCtx(context.Background(), time.Millisecond) {
		t.Error("sleepCtx")
	}
	if truncate("abc", 5) != "abc" || truncate("abcdef", 2) != "ab" {
		t.Error("truncate")
	}
}

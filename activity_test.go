package pulse

import (
	"context"
	"encoding/json"
	"strings"
	"sync"
	"testing"
	"time"
)

// fixedClock replaces the client's clock with one the test moves by hand.
func fixedClock(c *Client) func(time.Duration) {
	var mu sync.Mutex
	now := t0
	c.now = func() time.Time { mu.Lock(); defer mu.Unlock(); return now }
	return func(d time.Duration) { mu.Lock(); defer mu.Unlock(); now = now.Add(d) }
}

type liveBody struct {
	Job, RunID, State, Step string
	Done, Total             *int64
}

func bodies(t *testing.T, in *ingest) []liveBody {
	t.Helper()
	var out []liveBody
	for _, raw := range in.got("/v1/activity") {
		var b struct {
			Job   string `json:"job"`
			RunID string `json:"run_id"`
			State string `json:"state"`
			Step  string `json:"step"`
			Done  *int64 `json:"done"`
			Total *int64 `json:"total"`
		}
		if err := json.Unmarshal(raw, &b); err != nil {
			t.Fatal(err)
		}
		out = append(out, liveBody{b.Job, b.RunID, b.State, b.Step, b.Done, b.Total})
	}
	return out
}

func TestActivityMatchesContract(t *testing.T) {
	in, srv := newIngest(t)
	c, el, _ := client(t, srv)
	run := c.StartRun("reconcile")
	run.Step("Reconciling new orders")
	run.Progress(340, 810)
	flush(t, c)
	got := in.got("/v1/activity")
	if len(got) != 1 {
		t.Fatalf("%d activity bodies", len(got))
	}
	golden(t, "pulse_go_activity.json", got[0])

	run.Finish(context.Background(), StatusSuccess)
	flush(t, c)
	got = in.got("/v1/activity")
	if len(got) != 2 {
		t.Fatalf("%d activity bodies", len(got))
	}
	golden(t, "pulse_go_activity_finished.json", got[1])
	if len(in.got("/v1/runs")) != 1 || el.all() != "" {
		t.Fatalf("runs %d, errors %q", len(in.got("/v1/runs")), el.all())
	}
	flush(t, c)
	if len(in.got("/v1/activity")) != 2 {
		t.Fatal("a finished run kept sending")
	}
}

func TestActivityLatestWinsAndHeartbeat(t *testing.T) {
	in, srv := newIngest(t)
	c, _, _ := client(t, srv)
	advance := fixedClock(c)
	run := c.StartRun("poll")
	run.Step("Fetching changed orders")
	run.Progress(5, 10)
	run.Step("Reconciling new orders") // clears the previous step's progress
	run.Progress(1, 0)                 // total unknown
	run.Progress(2, 0)
	flush(t, c)
	advance(30 * time.Second)
	flush(t, c) // unchanged and under a minute: nothing
	advance(30 * time.Second)
	flush(t, c) // a minute since the last send: repeated
	run.Step("Reconciling new orders")
	advance(time.Second)
	flush(t, c) // same step is no change
	run.Step("  " + strings.Repeat("é", 100) + " ")
	run.Progress(-5, maxActivityCount+1)
	flush(t, c)

	b := bodies(t, in)
	if len(b) != 3 {
		t.Fatalf("%d bodies: %+v", len(b), b)
	}
	if b[0].Step != "Reconciling new orders" || *b[0].Done != 2 || b[0].Total != nil || b[1].Step != b[0].Step || *b[1].Done != 2 {
		t.Fatalf("first = %+v, heartbeat = %+v", b[0], b[1])
	}
	if b[2].Step != strings.Repeat("é", maxStep) || *b[2].Done != 0 || *b[2].Total != maxActivityCount {
		t.Fatalf("clamped = %+v", b[2])
	}
	run.Finish(context.Background(), StatusSuccess)
	run.Step("late")
	run.Progress(1, 1)
	flush(t, c)
	if b := bodies(t, in); len(b) != 4 || b[3].State != "finished" || b[3].Step != "" || b[3].Done != nil {
		t.Fatalf("finished = %+v", b)
	}
}

func TestShortRunSendsNoActivity(t *testing.T) {
	in, srv := newIngest(t)
	c, _, _ := client(t, srv)
	run := c.StartRun("poll")
	run.Step("Polling")
	run.Finish(context.Background(), StatusSuccess)
	flush(t, c)
	if len(in.got("/v1/activity")) != 0 || len(c.live) != 0 {
		t.Fatalf("activity = %d, live = %d", len(in.got("/v1/activity")), len(c.live))
	}
}

func TestActivityFailuresAreRetriedAndReportedOnce(t *testing.T) {
	in, srv := newIngest(t)
	c, el, _ := client(t, srv)
	advance := fixedClock(c)
	in.status = []int{503, 503}
	run := c.StartRun("poll")
	flush(t, c)
	flush(t, c)
	in.mu.Lock()
	hits := in.hits
	in.mu.Unlock()
	if n := strings.Count(el.all(), "live activity for poll not sent"); n != 1 || hits != 2 {
		t.Fatalf("reported %d times after %d hits: %s", n, hits, el.all())
	}
	flush(t, c) // the next attempt gets through
	advance(time.Second)
	run.Progress(1, 2)
	in.status = []int{503}
	flush(t, c)
	if n := strings.Count(el.all(), "not sent"); n != 2 {
		t.Fatalf("a new failure after a success was not reported: %s", el.all())
	}

	in.status = []int{401, 401} // the run report may get there first
	run.Finish(context.Background(), StatusSuccess)
	flush(t, c) // the finished update fails, is reported and not retried
	if n := strings.Count(el.all(), "not sent"); n != 3 || len(c.live) != 0 {
		t.Fatalf("errors %s, live %d", el.all(), len(c.live))
	}
	if b := bodies(t, in); len(b) != 1 || b[0].State != "running" {
		t.Fatalf("bodies = %+v", b)
	}
}

func TestActivitySentOnInterval(t *testing.T) {
	in, srv := newIngest(t)
	c, _, _ := client(t, srv, func(cfg *Config) { cfg.ActivityInterval = 20 * time.Millisecond })
	run := c.StartRun("poll")
	defer run.Finish(context.Background(), StatusSuccess)
	run.Step("Polling")
	deadline := time.Now().Add(3 * time.Second)
	for len(in.got("/v1/activity")) == 0 {
		if time.Now().After(deadline) {
			t.Fatal("activity never sent")
		}
		time.Sleep(10 * time.Millisecond)
	}
}

func TestLiveRunsAreBounded(t *testing.T) {
	in, srv := newIngest(t)
	c, _, _ := client(t, srv)
	for i := 0; i < maxLiveRuns+5; i++ {
		c.StartRun("poll")
	}
	flush(t, c)
	if n := len(in.got("/v1/activity")); n != maxLiveRuns {
		t.Fatalf("%d activity bodies", n)
	}
}

func TestActivityNoop(t *testing.T) {
	var run *Run
	run.Step("x")
	run.Progress(1, 2)
	New(Config{}).StartRun("poll").Step("x")
}

func TestStepTimingsInRunReport(t *testing.T) {
	in, srv := newIngest(t)
	c, _, _ := client(t, srv)
	advance := fixedClock(c)
	run := c.StartRun("reconcile")
	advance(2 * time.Second) // before the first step: not timed
	run.Step("Fetching changed orders")
	advance(10 * time.Second)
	run.Step("Reconciling new orders")
	advance(30 * time.Second)
	run.Step("Reconciling new orders") // same step: no change
	advance(time.Second)
	run.Step("Fetching changed orders") // a repeated step adds to its total
	advance(5 * time.Second)
	run.Step("")
	advance(time.Minute) // no step: not timed
	run.Finish(context.Background(), StatusSuccess)
	run.Step("late")
	flush(t, c)

	var rep struct {
		Steps []struct {
			Name string `json:"name"`
			Ms   int64  `json:"ms"`
		} `json:"steps"`
	}
	_ = json.Unmarshal(in.got("/v1/runs")[0], &rep)
	if len(rep.Steps) != 2 || rep.Steps[0].Name != "Fetching changed orders" || rep.Steps[0].Ms != 15000 ||
		rep.Steps[1].Name != "Reconciling new orders" || rep.Steps[1].Ms != 31000 {
		t.Fatalf("steps = %+v", rep.Steps)
	}
}

func TestStepTimingLimits(t *testing.T) {
	in, srv := newIngest(t)
	c, _, _ := client(t, srv)
	advance := fixedClock(c)
	run := c.StartRun("poll")
	for i := 0; i < maxSteps+3; i++ {
		run.Step("step " + strings.Repeat("x", i))
		advance(time.Second)
	}
	run.Step("long")
	advance(8 * 24 * time.Hour)
	run.Finish(context.Background(), StatusSuccess)
	quick := c.StartRun("poll")
	quick.Finish(context.Background(), StatusSuccess)
	flush(t, c)

	var rep struct {
		Steps []struct{ Ms int64 } `json:"steps"`
	}
	runs := in.got("/v1/runs")
	_ = json.Unmarshal(runs[0], &rep)
	if len(rep.Steps) != maxSteps || rep.Steps[0].Ms != 1000 {
		t.Fatalf("%d steps: %+v", len(rep.Steps), rep.Steps)
	}
	if strings.Contains(string(runs[1]), `"steps"`) {
		t.Error("a run without steps sent an empty list")
	}

	long := c.StartRun("poll")
	long.Step("long")
	advance(8 * 24 * time.Hour)
	long.Finish(context.Background(), StatusSuccess)
	flush(t, c)
	_ = json.Unmarshal(in.got("/v1/runs")[2], &rep)
	if rep.Steps[0].Ms != maxStepTime.Milliseconds() {
		t.Fatalf("long step = %d ms", rep.Steps[0].Ms)
	}
}

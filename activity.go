package pulse

import (
	"context"
	"encoding/json"
	"fmt"
	"strings"
	"time"
)

// Live activity limits (ingest API v1, POST /v1/activity).
const (
	maxStep          = 80
	maxActivityCount = 10_000_000_000_000
	maxLiveRuns      = 100
	maxSteps         = 20
	maxStepTime      = 7 * 24 * time.Hour
	heartbeat        = time.Minute
)

// activity is a run's live state, guarded by Run.mu.
type activity struct {
	step        string
	done, total int64
	hasDone     bool
	hasTotal    bool
	dirty       bool
	sent        time.Time // zero until the first update is delivered
	failing     bool
	stepAt      time.Time
	timings     []stepTiming
}

// stepTiming is the total time a run spent in one named step, reported in the run report.
type stepTiming struct {
	name string
	took time.Duration
}

// Step says what the run is doing now, in a short plain phrase such as "Reconciling new orders". It clears the
// progress of the previous step, and times each step for the run report; an empty name ends the current step.
// Shown live on the dashboard; never put personal data in it.
func (r *Run) Step(name string) {
	if r == nil {
		return
	}
	name = truncate(strings.TrimSpace(name), maxStep)
	now := r.c.now()
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.finished || name == r.live.step {
		return
	}
	r.endStep(now)
	r.live.step, r.live.stepAt, r.live.hasDone, r.live.hasTotal, r.live.dirty = name, now, false, false, true
}

// endStep adds the time since the current step began to its total. Steps beyond the first 20 names are not timed.
func (r *Run) endStep(now time.Time) {
	if r.live.step == "" {
		return
	}
	took := max(now.Sub(r.live.stepAt), 0)
	for i := range r.live.timings {
		if r.live.timings[i].name == r.live.step {
			r.live.timings[i].took += took
			return
		}
	}
	if len(r.live.timings) < maxSteps {
		r.live.timings = append(r.live.timings, stepTiming{r.live.step, took})
	}
}

// stepTimes is the run report's "steps": each step's total time in the order the steps began.
func (r *Run) stepTimes() []map[string]any {
	out := make([]map[string]any, 0, len(r.live.timings))
	for _, t := range r.live.timings {
		out = append(out, map[string]any{"name": t.name, "ms": min(t.took, maxStepTime).Milliseconds()})
	}
	return out
}

// Progress reports how far the current step has got. total <= 0 means the total is unknown.
func (r *Run) Progress(done, total int64) {
	if r == nil {
		return
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.finished {
		return
	}
	r.live.done, r.live.hasDone = clampCount(done), true
	r.live.total, r.live.hasTotal = clampCount(total), total > 0
	r.live.dirty = true
}

func clampCount(n int64) int64 { return max(0, min(n, maxActivityCount)) }

// track adds a new run to the set whose live state the client sends.
func (c *Client) track(r *Run) {
	c.liveMu.Lock()
	defer c.liveMu.Unlock()
	if len(c.live) < maxLiveRuns {
		c.live[r] = struct{}{}
	}
}

// update returns the body to send for r now, if any, and whether r is done with live updates.
func (r *Run) update(now time.Time) (body []byte, last bool) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.finished && r.live.sent.IsZero() {
		return nil, true // never shown as running, so there is nothing to clear
	}
	if !r.finished && !r.live.dirty && now.Sub(r.live.sent) < heartbeat {
		return nil, false
	}
	b := map[string]any{"job": r.job, "run_id": r.id, "state": "running"}
	if r.finished {
		b["state"] = "finished"
	} else {
		if r.live.step != "" {
			b["step"] = r.live.step
		}
		if r.live.hasDone {
			b["done"] = r.live.done
		}
		if r.live.hasTotal {
			b["total"] = r.live.total
		}
	}
	r.live.dirty = false
	raw, _ := json.Marshal(b) // strings and integers only, so this cannot fail
	return raw, r.finished
}

// delivered records the outcome of sending r's update and says whether to report the error.
func (r *Run) delivered(now time.Time, err error) bool {
	r.mu.Lock()
	defer r.mu.Unlock()
	if err == nil {
		r.live.sent, r.live.failing = now, false
		return false
	}
	r.live.dirty = true // try again next time
	first := !r.live.failing
	r.live.failing = true
	return first
}

// sendActivity sends the latest state of every open run that changed, or is due a heartbeat. One attempt each:
// a newer state replaces a lost one. Sends are serialised so a run's updates arrive in order.
func (c *Client) sendActivity(ctx context.Context) {
	c.sendMu.Lock()
	defer c.sendMu.Unlock()
	c.liveMu.Lock()
	runs := make([]*Run, 0, len(c.live))
	for r := range c.live {
		runs = append(runs, r)
	}
	c.liveMu.Unlock()
	for _, r := range runs {
		now := c.now()
		body, last := r.update(now)
		if last {
			c.liveMu.Lock()
			delete(c.live, r)
			c.liveMu.Unlock()
		}
		if body == nil {
			continue
		}
		_, _, err := c.post(ctx, request{path: "/v1/activity", body: body})
		if first := r.delivered(now, err); err != nil && (first || last) {
			c.report(fmt.Errorf("pulse: live activity for %s not sent: %w", r.job, err))
		}
	}
}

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
}

// Step says what the run is doing now, in a short plain phrase such as "Reconciling new orders". It clears the
// progress of the previous step. Shown live on the dashboard; never put personal data in it.
func (r *Run) Step(name string) {
	if r == nil {
		return
	}
	name = truncate(strings.TrimSpace(name), maxStep)
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.finished || name == r.live.step {
		return
	}
	r.live.step, r.live.hasDone, r.live.hasTotal, r.live.dirty = name, false, false, true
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

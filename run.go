package pulse

import (
	"context"
	"crypto/rand"
	"encoding/json"
	"fmt"
	"maps"
	"strconv"
	"sync"
	"time"
)

// Status is how a run ended.
type Status string

// Run statuses. Partial means the run finished with some record-level errors.
const (
	StatusSuccess Status = "success"
	StatusPartial Status = "partial"
	StatusFailed  Status = "failed"
)

// Run collects one job run's counts and errors. Safe for concurrent use. A nil *Run is a valid no-op.
type Run struct {
	c       *Client
	job     string
	id      string
	started time.Time

	mu       sync.Mutex
	counts   map[string]int64
	errors   []runError
	dropped  int
	meta     map[string]string
	finished bool
	live     activity
}

type runError struct {
	Code    string `json:"code"`
	Message string `json:"message,omitempty"`
	Ref     string `json:"ref,omitempty"`
}

// StartRun begins a run of job. Each run gets a random run_id so retried sends are not counted twice. While the run
// is open its live state is sent every ActivityInterval when it changes, and repeated every minute.
func (c *Client) StartRun(job string) *Run {
	if !c.Enabled() {
		return nil
	}
	r := &Run{c: c, job: job, id: c.newID(), started: c.now().UTC(), counts: map[string]int64{}, live: activity{dirty: true}}
	c.track(r)
	return r
}

// Count adds n to the named count. Calls after Finish are ignored. "error" is treated as the run's error count. At most 20 names are kept.
func (r *Run) Count(name string, n int64) {
	if r == nil {
		return
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.finished {
		return
	}
	if _, ok := r.counts[name]; !ok && len(r.counts) >= maxCounts {
		return
	}
	r.counts[name] += n
}

// RunError records a record-level error. ref identifies the record ("contact 10234"); never send names, emails or
// phone numbers. The first 50 are kept and the number dropped is reported.
func (r *Run) RunError(code, message, ref string) {
	if r == nil {
		return
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.finished {
		return
	}
	if len(r.errors) >= maxErrors {
		r.dropped++
		return
	}
	r.errors = append(r.errors, runError{Code: code, Message: truncate(message, maxMessage), Ref: truncate(ref, maxRef)})
}

// Meta attaches a string to the run report, such as "dry_run". At most 20 keys are kept.
func (r *Run) Meta(key, value string) {
	if r == nil {
		return
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.finished {
		return
	}
	if r.meta == nil {
		r.meta = map[string]string{}
	}
	if _, ok := r.meta[key]; !ok && len(r.meta) >= maxMeta-1 { // one slot reserved for the dropped-errors count
		return
	}
	r.meta[key] = truncate(value, maxValue)
}

// Finish ends the run and queues its report. It never blocks; only the first call has any effect.
// ctx carries no cancellation: delivery happens in the background, so a cancelled job context still reports.
func (r *Run) Finish(_ context.Context, status Status) {
	if r == nil {
		return
	}
	r.mu.Lock()
	if r.finished {
		r.mu.Unlock()
		return
	}
	r.finished = true
	end := r.c.now().UTC()
	body := map[string]any{
		"job":         r.job,
		"run_id":      r.id,
		"status":      string(status),
		"started_at":  r.started.Format(time.RFC3339),
		"finished_at": end.Format(time.RFC3339),
	}
	r.endStep(end)
	if len(r.live.timings) > 0 {
		body["steps"] = r.stepTimes()
	}
	if len(r.counts) > 0 {
		body["counts"] = maps.Clone(r.counts)
	}
	if len(r.errors) > 0 {
		body["errors"] = r.errors
	}
	meta := maps.Clone(r.meta)
	if r.dropped > 0 {
		if meta == nil {
			meta = map[string]string{}
		}
		meta[droppedKey] = strconv.Itoa(r.dropped)
	}
	if len(meta) > 0 {
		body["meta"] = meta
	}
	errs := r.errors
	r.mu.Unlock()

	// Trim errors until the report fits the 64 KB body limit; the count of dropped errors is kept.
	for {
		raw, err := json.Marshal(body)
		if err != nil {
			r.c.report(fmt.Errorf("pulse: encode run %s: %w", r.job, err))
			return
		}
		if len(raw) <= maxBody || len(errs) == 0 {
			r.c.enqueueBody("/v1/runs", raw)
			return
		}
		keep := len(errs) / 2
		if meta == nil {
			meta = map[string]string{}
			body["meta"] = meta
		}
		meta[droppedKey] = strconv.Itoa(r.dropped + len(r.errors) - keep)
		errs = errs[:keep]
		body["errors"] = errs
	}
}

func newUUID() string {
	var b [16]byte
	_, _ = rand.Read(b[:]) // crypto/rand.Read never fails on supported platforms
	b[6] = b[6]&0x0f | 0x40
	b[8] = b[8]&0x3f | 0x80
	return fmt.Sprintf("%x-%x-%x-%x-%x", b[0:4], b[4:6], b[6:8], b[8:10], b[10:16])
}

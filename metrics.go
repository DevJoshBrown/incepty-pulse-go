package pulse

import (
	"context"
	"encoding/json"
	"fmt"
	"math"
	"sort"
	"strings"
	"sync"
)

// Label is a metric label. "job" is reserved and recommended; at most 2 other labels per point.
type Label struct{ Key, Value string }

// L builds a Label.
func L(key, value string) Label { return Label{key, value} }

// Gauge records the latest value of a measurement, such as a queue depth. Sent every FlushInterval.
func (c *Client) Gauge(name string, value float64, labels ...Label) {
	if c.Enabled() {
		c.metrics.add(name, value, false, labels, c)
	}
}

// Counter adds delta to a count, such as records synced. The sum since the last send is sent every FlushInterval.
func (c *Client) Counter(name string, delta float64, labels ...Label) {
	if c.Enabled() {
		c.metrics.add(name, delta, true, labels, c)
	}
}

type point struct {
	Name   string            `json:"name"`
	Value  float64           `json:"value"`
	Labels map[string]string `json:"labels,omitempty"`
}

type series struct {
	mu      sync.Mutex
	max     int
	points  map[string]*point
	dropped int
}

func newSeries(max int) *series { return &series{max: max, points: map[string]*point{}} }

func (s *series) add(name string, v float64, sum bool, labels []Label, c *Client) {
	if math.IsNaN(v) || math.IsInf(v, 0) {
		c.report(fmt.Errorf("pulse: metric %s dropped: value must be finite", name))
		return
	}
	var lm map[string]string
	if len(labels) > 0 {
		lm = make(map[string]string, len(labels))
		for _, l := range labels {
			lm[l.Key] = truncate(l.Value, maxLabelValue)
		}
	}
	free := len(lm)
	if _, ok := lm["job"]; ok {
		free--
	}
	if len(lm) > maxLabels || free > maxLabels-1 {
		c.report(fmt.Errorf("pulse: metric %s dropped: at most %d labels, %d besides job", name, maxLabels, maxLabels-1))
		return
	}
	key := seriesKey(name, lm)
	s.mu.Lock()
	defer s.mu.Unlock()
	p, ok := s.points[key]
	if !ok {
		if len(s.points) >= s.max {
			s.dropped++ // reported on the next send, outside the lock
			return
		}
		p = &point{Name: name, Labels: lm}
		s.points[key] = p
	}
	if sum {
		p.Value += v
	} else {
		p.Value = v
	}
}

func seriesKey(name string, labels map[string]string) string {
	keys := make([]string, 0, len(labels))
	for k := range labels {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	var b strings.Builder
	b.WriteString(name)
	for _, k := range keys {
		b.WriteString("\x00" + k + "=" + labels[k])
	}
	return b.String()
}

func (s *series) take() ([]point, int) {
	s.mu.Lock()
	defer s.mu.Unlock()
	out := make([]point, 0, len(s.points))
	for _, p := range s.points {
		out = append(out, *p)
	}
	dropped := s.dropped
	s.points, s.dropped = map[string]*point{}, 0
	sort.Slice(out, func(i, j int) bool { return out[i].Name < out[j].Name })
	return out, dropped
}

// sendMetrics sends everything collected since the last send, 250 points per request.
func (c *Client) sendMetrics(ctx context.Context) {
	pts, dropped := c.metrics.take()
	if dropped > 0 {
		c.report(fmt.Errorf("pulse: %d metric updates dropped: more than %d series", dropped, c.metrics.max))
	}
	for len(pts) > 0 {
		n := min(len(pts), maxPoints)
		body, err := json.Marshal(map[string]any{"points": pts[:n]})
		pts = pts[n:]
		if err != nil {
			c.report(fmt.Errorf("pulse: encode metrics: %w", err))
			continue
		}
		c.send(ctx, request{path: "/v1/metrics", body: body})
	}
}

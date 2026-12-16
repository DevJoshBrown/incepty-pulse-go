package main

import (
	"bytes"
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"strings"
	"sync"
	"testing"
	"time"
)

const secret = "s3cr3t-test-token"

type ingest struct {
	mu      sync.Mutex
	reports []map[string]any
	live    []map[string]any
	auth    []string
	URL     string
}

func (i *ingest) runs() []map[string]any {
	i.mu.Lock()
	defer i.mu.Unlock()
	return append([]map[string]any(nil), i.reports...)
}

func newIngest(t *testing.T) *ingest {
	t.Helper()
	in := &ingest{}
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var body map[string]any
		_ = json.NewDecoder(r.Body).Decode(&body)
		in.mu.Lock()
		if r.URL.Path == "/v1/runs" {
			in.reports = append(in.reports, body)
			in.auth = append(in.auth, r.Header.Get("Authorization"))
		}
		if r.URL.Path == "/v1/activity" {
			in.live = append(in.live, body)
		}
		in.mu.Unlock()
		w.WriteHeader(http.StatusAccepted)
		_, _ = w.Write([]byte(`{"accepted":1}`))
	}))
	t.Cleanup(srv.Close)
	in.URL = srv.URL
	return in
}

func needSh(t *testing.T) {
	t.Helper()
	if _, err := exec.LookPath("sh"); err != nil {
		t.Skip("needs a POSIX sh")
	}
}

func env(in *ingest, extra ...string) []string {
	e := []string{"PATH=" + os.Getenv("PATH"), "PULSE_ENDPOINT=" + in.URL, "PULSE_TOKEN=" + secret}
	return append(e, extra...)
}

func do(t *testing.T, environ []string, args ...string) (code int, stdout, stderr string) {
	t.Helper()
	var out, errb bytes.Buffer
	code = run(context.Background(), args, environ, strings.NewReader(""), &out, &errb)
	return code, out.String(), errb.String()
}

func TestSuccessIsReportedAsOneRun(t *testing.T) {
	needSh(t)
	in := newIngest(t)
	code, _, stderr := do(t, env(in), "--job", "extract", "--", "sh", "-c", "exit 0")
	if code != 0 || stderr != "" {
		t.Fatalf("code = %d, stderr = %q", code, stderr)
	}
	runs := in.runs()
	if len(runs) != 1 || runs[0]["job"] != "extract" || runs[0]["status"] != "success" || runs[0]["run_id"] == "" {
		t.Fatalf("reports = %+v", runs)
	}
	if in.auth[0] != "Bearer "+secret {
		t.Fatalf("Authorization = %q", in.auth[0])
	}
	started, _ := time.Parse(time.RFC3339, runs[0]["started_at"].(string))
	finished, _ := time.Parse(time.RFC3339, runs[0]["finished_at"].(string))
	if started.IsZero() || finished.Before(started) {
		t.Fatalf("times = %v, %v", runs[0]["started_at"], runs[0]["finished_at"])
	}
}

func TestFailureKeepsTheExitStatusAndIsReported(t *testing.T) {
	needSh(t)
	in := newIngest(t)
	code, _, _ := do(t, env(in), "--job", "extract", "--", "sh", "-c", "exit 3")
	if code != 3 {
		t.Fatalf("exit code = %d, want the command's own 3", code)
	}
	runs := in.runs()
	if len(runs) != 1 || runs[0]["status"] != "failed" {
		t.Fatalf("reports = %+v", runs)
	}
	errs, _ := runs[0]["errors"].([]any)
	first, _ := errs[0].(map[string]any)
	if len(errs) != 1 || first["code"] != "exit_status" || !strings.Contains(first["message"].(string), "status 3") {
		t.Fatalf("errors = %+v", errs)
	}
}

func TestOutputPassesThroughAndIsNeverSent(t *testing.T) {
	needSh(t)
	in := newIngest(t)
	code, stdout, stderr := do(t, env(in), "--job", "extract", "--", "sh", "-c", "echo visible-out; echo visible-err >&2")
	if code != 0 || stdout != "visible-out\n" || !strings.Contains(stderr, "visible-err") {
		t.Fatalf("code = %d, stdout = %q, stderr = %q", code, stdout, stderr)
	}
	raw, _ := json.Marshal(in.runs())
	if strings.Contains(string(raw), "visible") {
		t.Fatalf("command output was sent to Pulse: %s", raw)
	}
}

func TestChildDoesNotGetTheTokenButKeepsTheRestOfItsEnvironment(t *testing.T) {
	needSh(t)
	in := newIngest(t)
	_, stdout, stderr := do(t, env(in, "KEEP_ME=yes"), "--job", "extract", "--", "sh", "-c", `echo "token=[$PULSE_TOKEN] keep=[$KEEP_ME]"`)
	if stdout != "token=[] keep=[yes]\n" {
		t.Fatalf("child saw %q", stdout)
	}
	if strings.Contains(stdout+stderr, secret) {
		t.Fatal("the token appeared in the output")
	}
}

func TestMetaFlagAndCommandThatCannotStart(t *testing.T) {
	needSh(t)
	in := newIngest(t)
	code, _, _ := do(t, env(in), "--job", "extract", "--meta", "dry_run=true", "--meta", "site=north", "--", "sh", "-c", "exit 0")
	meta, _ := in.runs()[0]["meta"].(map[string]any)
	if code != 0 || meta["dry_run"] != "true" || meta["site"] != "north" {
		t.Fatalf("code = %d, meta = %+v", code, meta)
	}

	code, _, stderr := do(t, env(in), "--job", "extract", "--", "definitely-not-a-command-xyz")
	if code != 127 {
		t.Fatalf("exit code = %d, want 127", code)
	}
	runs := in.runs()
	last := runs[len(runs)-1]
	errs, _ := last["errors"].([]any)
	first, _ := errs[0].(map[string]any)
	if last["status"] != "failed" || first["code"] != "start_failed" {
		t.Fatalf("report = %+v", last)
	}
	if strings.Contains(stderr, secret) {
		t.Fatal("the token appeared in stderr")
	}
}

func TestWithoutConfigTheCommandStillRuns(t *testing.T) {
	needSh(t)
	code, stdout, stderr := do(t, []string{"PATH=" + os.Getenv("PATH")}, "--job", "extract", "--", "sh", "-c", "echo ran; exit 4")
	if code != 4 || stdout != "ran\n" || !strings.Contains(stderr, "not reporting") {
		t.Fatalf("code = %d, stdout = %q, stderr = %q", code, stdout, stderr)
	}
}

func TestUsageErrorsRunNothingAndSendNothing(t *testing.T) {
	needSh(t)
	in := newIngest(t)
	marker := t.TempDir() + "/ran"
	for _, c := range []struct {
		name string
		args []string
	}{
		{"no job", []string{"--", "sh", "-c", "touch " + marker}},
		{"bad job name", []string{"--job", "Bad-Name", "--", "sh", "-c", "touch " + marker}},
		{"no command", []string{"--job", "extract"}},
		{"bad meta", []string{"--job", "extract", "--meta", "novalue", "--", "sh", "-c", "touch " + marker}},
		{"token as a flag", []string{"--job", "extract", "--token", secret, "--", "sh", "-c", "touch " + marker}},
	} {
		code, _, stderr := do(t, env(in), c.args...)
		if code != 2 || stderr == "" || strings.Contains(stderr, secret) {
			t.Errorf("%s: code = %d, stderr = %q", c.name, code, stderr)
		}
	}
	if _, err := os.Stat(marker); err == nil {
		t.Fatal("a command ran despite a usage error")
	}
	if n := len(in.runs()); n != 0 {
		t.Fatalf("%d reports sent for usage errors", n)
	}
}

func TestStopSignalIsForwardedAndReported(t *testing.T) {
	needSh(t)
	old := waitDelay
	waitDelay = 300 * time.Millisecond // dash leaves its sleep child holding the output pipes
	defer func() { waitDelay = old }()
	in := newIngest(t)
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan int, 1)
	go func() {
		done <- run(ctx, []string{"--job", "extract", "--", "sh", "-c", "sleep 30"}, env(in), strings.NewReader(""), &bytes.Buffer{}, &bytes.Buffer{})
	}()
	time.Sleep(300 * time.Millisecond)
	cancel()
	select {
	case code := <-done:
		if code != 143 {
			t.Fatalf("exit code = %d, want 143 (128 + SIGTERM)", code)
		}
	case <-time.After(10 * time.Second):
		t.Fatal("the stop signal was not forwarded")
	}
	runs := in.runs()
	errs, _ := runs[0]["errors"].([]any)
	first, _ := errs[0].(map[string]any)
	if len(runs) != 1 || runs[0]["status"] != "failed" || first["code"] != "killed" {
		t.Fatalf("reports = %+v", runs)
	}
}

func TestAnUnreachablePulseNeverChangesTheExitStatus(t *testing.T) {
	needSh(t)
	srv := httptest.NewServer(http.NotFoundHandler())
	url := srv.URL
	srv.Close()
	start := time.Now()
	code, _, stderr := do(t, []string{"PATH=" + os.Getenv("PATH"), "PULSE_ENDPOINT=" + url, "PULSE_TOKEN=" + secret},
		"--report-timeout", "1s", "--job", "extract", "--", "sh", "-c", "exit 0")
	if code != 0 || time.Since(start) > 5*time.Second || strings.Contains(stderr, secret) {
		t.Fatalf("code = %d after %s, stderr = %q", code, time.Since(start), stderr)
	}
}

func TestALeftoverBackgroundProcessDoesNotTurnSuccessIntoFailure(t *testing.T) {
	needSh(t)
	old := waitDelay
	waitDelay = 300 * time.Millisecond
	defer func() { waitDelay = old }()
	in := newIngest(t)
	code, _, _ := do(t, env(in), "--job", "extract", "--", "sh", "-c", "sleep 3 & exit 0")
	if code != 0 {
		t.Fatalf("exit code = %d, want 0", code)
	}
	if runs := in.runs(); len(runs) != 1 || runs[0]["status"] != "success" {
		t.Fatalf("reports = %+v", runs)
	}
}

func TestLongCommandShowsAsRunning(t *testing.T) {
	needSh(t)
	defer func(d time.Duration) { activityInterval = d }(activityInterval)
	activityInterval = 20 * time.Millisecond
	in := newIngest(t)
	if code, _, stderr := do(t, env(in), "--job", "extract", "--", "sh", "-c", "sleep 0.3"); code != 0 || stderr != "" {
		t.Fatalf("code = %d, stderr = %q", code, stderr)
	}
	in.mu.Lock()
	defer in.mu.Unlock()
	runID := in.reports[0]["run_id"]
	if len(in.live) != 2 || in.live[0]["state"] != "running" || in.live[1]["state"] != "finished" ||
		in.live[0]["job"] != "extract" || in.live[1]["run_id"] != runID {
		t.Fatalf("activity = %+v", in.live)
	}
}

// Command pulse-run runs another command and reports how it went to Pulse as one run of a job, so any script,
// systemd unit or cron job can be monitored without code changes. While the command runs, the dashboard shows the
// job as running.
//
//	pulse-run --job extract -- /opt/orderwise/bin/sync --full
//
// PULSE_ENDPOINT and PULSE_TOKEN come from the environment. The token is never accepted as a flag, because command
// lines are visible to other users. Without them the command still runs and pulse-run exits with its status.
// The command's output is never sent to Pulse, and the command does not receive PULSE_TOKEN.
package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"io"
	"os"
	"os/exec"
	"os/signal"
	"regexp"
	"strings"
	"syscall"
	"time"

	pulse "github.com/DevJoshBrown/incepty-pulse-go"
)

const (
	exitUsage    = 2
	exitNoStart  = 127
	exitSignaled = 128
)

var namePattern = regexp.MustCompile(`^[a-z][a-z0-9_]{0,63}$`)

// waitDelay bounds how long pulse-run waits for output pipes after the command itself has ended. A script's leftover
// child processes can hold them open; the command's own result is already known by then.
var waitDelay = 2 * time.Second

// activityInterval is how often the run's live state is sent; tests shorten it.
var activityInterval = pulse.DefaultActivityInterval

func main() {
	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()
	os.Exit(run(ctx, os.Args[1:], os.Environ(), os.Stdin, os.Stdout, os.Stderr))
}

type metaFlags []string

func (m *metaFlags) String() string     { return strings.Join(*m, ",") }
func (m *metaFlags) Set(v string) error { *m = append(*m, v); return nil }

// run does the work and returns the process exit code. ctx ending (SIGINT or SIGTERM) stops the command.
func run(ctx context.Context, args, environ []string, stdin io.Reader, stdout, stderr io.Writer) int {
	fs := flag.NewFlagSet("pulse-run", flag.ContinueOnError)
	fs.SetOutput(stderr)
	job := fs.String("job", "", "job name, as registered in Pulse (required)")
	reportTimeout := fs.Duration("report-timeout", 5*time.Second, "how long to wait for the report to be sent after the command ends")
	var meta metaFlags
	fs.Var(&meta, "meta", "key=value to attach to the run report (repeatable)")
	fs.Usage = func() {
		fmt.Fprintln(stderr, "usage: pulse-run --job NAME [--meta key=value]... [--report-timeout 5s] -- command [args...]")
		fs.PrintDefaults()
	}
	if err := fs.Parse(args); err != nil {
		return exitUsage
	}
	command := fs.Args()
	switch {
	case *job == "":
		fmt.Fprintln(stderr, "pulse-run: --job is required")
	case !namePattern.MatchString(*job):
		fmt.Fprintf(stderr, "pulse-run: --job %q must match %s\n", *job, namePattern)
	case len(command) == 0:
		fmt.Fprintln(stderr, "pulse-run: no command given (put it after --)")
	default:
		goto parseMeta
	}
	fs.Usage()
	return exitUsage

parseMeta:
	pairs := map[string]string{}
	for _, kv := range meta {
		k, v, ok := strings.Cut(kv, "=")
		if !ok || !namePattern.MatchString(k) {
			fmt.Fprintf(stderr, "pulse-run: --meta %q must look like key=value, with a lower-case key\n", kv)
			return exitUsage
		}
		pairs[k] = v
	}

	endpoint, token := lookup(environ, "PULSE_ENDPOINT"), lookup(environ, "PULSE_TOKEN")
	client := pulse.New(pulse.Config{
		Endpoint:         endpoint,
		Token:            token,
		ActivityInterval: activityInterval,
		OnError:          func(err error) { fmt.Fprintln(stderr, "pulse-run: not reported:", err) },
	})
	if !client.Enabled() {
		fmt.Fprintln(stderr, "pulse-run: PULSE_ENDPOINT and PULSE_TOKEN are not both set; running the command, not reporting")
	}
	r := client.StartRun(*job)
	for k, v := range pairs {
		r.Meta(k, v)
	}

	code, outcome := execute(ctx, command, withoutToken(environ), stdin, stdout, stderr)
	status := pulse.StatusSuccess
	if outcome != nil {
		status = pulse.StatusFailed
		r.RunError(outcome.code, outcome.message, "")
	}
	r.Finish(ctx, status)

	flushCtx, cancel := context.WithTimeout(context.Background(), *reportTimeout)
	defer cancel()
	_ = client.Close(flushCtx) // reporting must never change the command's own result
	return code
}

type failure struct{ code, message string }

// execute runs the command and returns the exit code to use and, when it failed, why.
func execute(ctx context.Context, command, environ []string, stdin io.Reader, stdout, stderr io.Writer) (int, *failure) {
	cmd := exec.Command(command[0], command[1:]...) // #nosec G204 -- running the operator's command is the whole point
	cmd.Env, cmd.Stdin, cmd.Stdout, cmd.Stderr = environ, stdin, stdout, stderr
	cmd.WaitDelay = waitDelay
	if err := cmd.Start(); err != nil {
		fmt.Fprintf(stderr, "pulse-run: could not start the command: %v\n", err)
		return exitNoStart, &failure{"start_failed", "could not start the command"}
	}

	// Pass a stop request on to the command, then let it finish and report how it ended.
	finished := make(chan struct{})
	go func() {
		select {
		case <-ctx.Done():
			if err := cmd.Process.Signal(syscall.SIGTERM); err != nil {
				_ = cmd.Process.Kill() // platforms without SIGTERM
			}
		case <-finished:
		}
	}()
	err := cmd.Wait()
	close(finished)
	if errors.Is(err, exec.ErrWaitDelay) && cmd.ProcessState != nil && cmd.ProcessState.Success() {
		err = nil // the command succeeded; only a leftover child kept its output open
	}

	var exitErr *exec.ExitError
	switch {
	case err == nil:
		return 0, nil
	case errors.As(err, &exitErr):
		if sig, ok := signalOf(exitErr.ProcessState); ok {
			return exitSignaled + sig, &failure{"killed", fmt.Sprintf("command was stopped by signal %d", sig)}
		}
		code := exitErr.ExitCode()
		return code, &failure{"exit_status", fmt.Sprintf("command exited with status %d", code)}
	}
	return 1, &failure{"wait_failed", "waiting for the command failed"}
}

func lookup(environ []string, key string) string {
	for _, kv := range environ {
		if v, ok := strings.CutPrefix(kv, key+"="); ok {
			return v
		}
	}
	return ""
}

// withoutToken drops PULSE_TOKEN: the wrapped command has no need of it.
func withoutToken(environ []string) []string {
	out := make([]string, 0, len(environ))
	for _, kv := range environ {
		if !strings.HasPrefix(kv, "PULSE_TOKEN=") {
			out = append(out, kv)
		}
	}
	return out
}

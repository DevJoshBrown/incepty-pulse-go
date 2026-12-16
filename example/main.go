// Command example shows how a service reports to Pulse. Run it with PULSE_ENDPOINT and PULSE_TOKEN set to send
// real reports, or without them to see that the client is a silent no-op.
package main

import (
	"context"
	"errors"
	"log"
	"os"
	"strconv"
	"time"

	pulse "github.com/DevJoshBrown/incepty-pulse-go"
)

func main() {
	p := pulse.New(pulse.Config{
		Endpoint: os.Getenv("PULSE_ENDPOINT"),
		Token:    os.Getenv("PULSE_TOKEN"),
		// Optional: see why data was dropped. Never logs the token.
		OnError: func(err error) { log.Print(err) },
	})
	// Send anything still queued before the process exits.
	defer func() {
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		_ = p.Close(ctx)
	}()
	log.Printf("pulse enabled: %v", p.Enabled())

	ctx := context.Background()
	run := p.StartRun("reconcile")
	run.Step("Reconciling contacts")
	ids := []int{10231, 10232, 10233, 10234}
	for i, id := range ids {
		run.Progress(int64(i), int64(len(ids)))
		if err := syncContact(id); err != nil {
			// Record ids only: never names, emails or phone numbers.
			run.RunError("cuseum_401", err.Error(), "contact "+strconv.Itoa(id))
			run.Count("error", 1)
			continue
		}
		run.Count("upserted", 1)
		p.Counter("records_synced", 1, pulse.L("job", "reconcile"))
	}
	run.Meta("dry_run", "false")
	run.Finish(ctx, pulse.StatusPartial)

	p.Error(ctx, pulse.LevelError, "hubspot_429", "rate limited after 3 retries", pulse.F("job", "poll"))
	p.Gauge("queue_depth", 4, pulse.L("job", "poll"))
}

func syncContact(id int) error {
	if id == 10234 {
		return errors.New("token refresh failed")
	}
	return nil
}

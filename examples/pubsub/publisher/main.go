// Command publisher is the source side of Example B (pub/sub).
//
// It registers itself with MeshHub and publishes a bounded number of events
// to a topic. It demonstrates:
//
//   - registration on startup (generation captured for deregistration)
//   - Publish with a structured result (subscribers/delivered/failed)
//   - partial publication (HTTP 206, "partially_published") as a normal,
//     reportable outcome — not an error worth hiding
//   - graceful shutdown on SIGINT/SIGTERM with deregistration
//
// It is a deliberately small, readable reference — not a framework.
package main

import (
	"context"
	"crypto/rand"
	"errors"
	"flag"
	"fmt"
	"log"
	"os"
	"os/signal"
	"reflect"
	"strings"
	"syscall"
	"time"

	sj "github.com/GenshIv/silentjson/v2"
	sdk "meshhub/sdk/go"
)

// EventPayload is the business payload published to the topic. It is an
// application type — not a MeshHub protocol structure.
type EventPayload struct {
	Event   string `json:"event"`
	Message string `json:"message"`
}

var eventRegistry = func() *sj.Registry {
	reg := sj.BuildRegistry(reflect.TypeOf(EventPayload{}))
	if reg.Err() != nil {
		panic("failed to build payload registry: " + reg.Err().Error())
	}
	return reg
}()

func marshalPayload(p EventPayload) []byte {
	buf := make([]byte, 0, 256)
	return sj.Marshal(&p, eventRegistry, buf)
}

func newID(prefix string) string {
	var b [8]byte
	if _, err := rand.Read(b[:]); err != nil {
		panic(err)
	}
	return fmt.Sprintf("%s-%x", prefix, b)
}

func envOr(key, fallback string) string {
	if v := os.Getenv(key); v != "" {
		return v
	}
	return fallback
}

func main() {
	os.Exit(run())
}

func run() int {
	defaultServiceID := envOr("MESHUB_SERVICE_ID", "event-publisher")
	defaultInstanceID := envOr("MESHUB_INSTANCE_ID", defaultServiceID+"-1")

	var (
		baseURL    = flag.String("base-url", envOr("MESHUB_BASE_URL", "http://localhost:8080"), "MeshHub base URL")
		serviceID  = flag.String("service-id", defaultServiceID, "Service ID to register as")
		instanceID = flag.String("instance-id", defaultInstanceID, "Instance ID to register as")
		topic      = flag.String("topic", "events", "Topic to publish to")
		credential = flag.String("credential", os.Getenv("MESHUB_CREDENTIAL"), "Bearer credential for protected deployments (omit for observe mode)")
		count      = flag.Int("count", 3, "Number of events to publish")
		interval   = flag.Duration("interval", 2*time.Second, "Pause between events")
	)
	flag.Parse()

	log.SetPrefix("[publisher] ")

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	opts := []sdk.Option{}
	if *credential != "" {
		opts = append(opts, sdk.WithCredential(*credential))
	}
	client, err := sdk.NewClient(*baseURL, opts...)
	if err != nil {
		log.Fatalf("configuration error: %v", err)
	}

	reg, err := client.Register(ctx, sdk.RegisterRequest{
		ServiceID:  *serviceID,
		InstanceID: *instanceID,
		Name:       "event-publisher",
		Version:    "1.0.0",
	})
	if err != nil {
		log.Fatalf("registration failed: %v", err)
	}
	log.Printf("registered as %s/%s (generation %d)", reg.ServiceID, reg.InstanceID, reg.Generation)

	// Registration marks the instance "registered" — NOT "healthy". The server
	// only routes to and polls instances that are healthy, and marks instances
	// unhealthy when the heartbeat goes stale (30s timeout). Heartbeat once at
	// startup; this program finishes well inside the timeout window.
	if _, err := client.Heartbeat(ctx, *serviceID, *instanceID, reg.Generation); err != nil {
		log.Printf("initial heartbeat: %v", err)
	}

	// Cleanup on shutdown: deregister with a bounded, fresh context.
	defer func() {
		shutdownCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		if _, err := client.Deregister(shutdownCtx, *serviceID, *instanceID, reg.Generation); err != nil {
			log.Printf("deregistration failed (the instance may already be gone): %v", err)
		} else {
			log.Printf("deregistered")
		}
	}()

	failures := 0
	for i := 1; i <= *count; i++ {
		if ctx.Err() != nil {
			log.Printf("interrupted after %d/%d events", i-1, *count)
			break
		}

		payload := EventPayload{
			Event:   "notification",
			Message: fmt.Sprintf("event %d/%d published by %s", i, *count, *serviceID),
		}
		event := &sdk.MessageEnvelope{
			MessageID: newID("evt"),
			TraceID:   newID("trace"),
			Source:    *serviceID,
			Type:      sdk.TypeEvent,
			Topic:     *topic,
			Timestamp: time.Now().Unix(),
			Payload:   sdk.RawMessage(marshalPayload(payload)),
		}

		result, err := client.Publish(ctx, event)
		if err != nil {
			// A publish failure is an error response (e.g. 500 publish_failed,
			// or a transport failure) — report it, keep publishing the rest.
			failures++
			var apiErr *sdk.APIError
			if errors.As(err, &apiErr) {
				log.Printf("event %d/%d: publish failed (HTTP %d, code %q): %s", i, *count, apiErr.StatusCode, apiErr.Code, apiErr.Message)
			} else {
				log.Printf("event %d/%d: transport failure: %v", i, *count, err)
			}
		} else {
			// 200 "published" and 206 "partially_published" both count as a
			// successful publication — the result is structured evidence of
			// fan-out, not an error to retry.
			if result.Status == "publish_failed" {
				failures++
				log.Printf("event %d/%d: publish_failed (no subscribers received it): subscribers=%d delivered=%d failed=%d errors=%s",
					i, *count, result.Subscribers, result.Delivered, result.Failed, strings.Join(result.Errors, "; "))
			} else {
				log.Printf("event %d/%d: %s — topic=%s subscribers=%d delivered=%d failed=%d",
					i, *count, result.Status, result.Topic, result.Subscribers, result.Delivered, result.Failed)
				if result.Failed > 0 {
					// Partial delivery: some subscribers could not be enqueued.
					// That is a reportable outcome, not something to silently retry.
					log.Printf("  partial delivery: %d subscriber(s) failed", result.Failed)
					for _, e := range result.Errors {
						log.Printf("  detail: %s", e)
					}
				}
			}
		}

		if i < *count && ctx.Err() == nil {
			select {
			case <-ctx.Done():
			case <-time.After(*interval):
			}
		}
	}

	if failures > 0 {
		log.Printf("%d event(s) did not publish successfully", failures)
		return 1
	}
	log.Printf("all %d events published", *count)
	return 0
}

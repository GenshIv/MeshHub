// Command subscriber is the receiving side of Example B (pub/sub).
//
// It registers itself with MeshHub, subscribes to a topic, and prints every
// event published to that topic as it arrives. It demonstrates:
//
//   - registration and subscription lifecycle (Register → Subscribe → … → Unsubscribe → Deregister)
//   - long polling (Poll) with a short window as the receive loop
//   - a 408 "timeout" response from Poll as a normal, expected outcome
//   - per-event payload decoding into a concrete application type
//   - graceful shutdown on SIGINT/SIGTERM with explicit unsubscribe + deregistration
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
	"syscall"
	"time"
	"unsafe"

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

func parsePayload(data []byte) (*EventPayload, error) {
	p := new(EventPayload)
	if err := sj.ParseObject(data, eventRegistry, unsafe.Pointer(p)); err != nil {
		return nil, err
	}
	return p, nil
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

// heartbeatLoop sends a heartbeat every 10s until ctx is canceled. It runs in a
// dedicated goroutine; the caller closes ctx and waits on done before deregistering.
func heartbeatLoop(ctx context.Context, client *sdk.Client, serviceID, instanceID string, generation int64, done chan<- struct{}) {
	defer close(done)
	ticker := time.NewTicker(10 * time.Second)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			if _, err := client.Heartbeat(ctx, serviceID, instanceID, generation); err != nil && !errors.Is(err, context.Canceled) {
				log.Printf("heartbeat: %v", err)
			}
		}
	}
}

func main() {
	defaultServiceID := envOr("MESHUB_SERVICE_ID", "event-subscriber")
	defaultInstanceID := envOr("MESHUB_INSTANCE_ID", defaultServiceID+"-1")

	var (
		baseURL    = flag.String("base-url", envOr("MESHUB_BASE_URL", "http://localhost:8080"), "MeshHub base URL")
		serviceID  = flag.String("service-id", defaultServiceID, "Service ID to register as")
		instanceID = flag.String("instance-id", defaultInstanceID, "Instance ID to register as")
		topic      = flag.String("topic", "events", "Topic to subscribe to")
		credential = flag.String("credential", os.Getenv("MESHUB_CREDENTIAL"), "Bearer credential for protected deployments (omit for observe mode)")
		pollWindow = flag.Duration("poll-timeout", time.Second, "Long-poll window for each receive attempt")
	)
	flag.Parse()

	log.SetPrefix("[subscriber] ")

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
		Name:       "event-subscriber",
		Version:    "1.0.0",
	})
	if err != nil {
		log.Fatalf("registration failed: %v", err)
	}
	log.Printf("registered as %s/%s (generation %d)", reg.ServiceID, reg.InstanceID, reg.Generation)

	// Registration marks the instance "registered" — NOT "healthy". The server
	// only routes to and polls instances that are healthy, and marks instances
	// unhealthy when the heartbeat goes stale (30s timeout). Heartbeat now and
	// on a cadence to keep the instance healthy.
	if _, err := client.Heartbeat(ctx, *serviceID, *instanceID, reg.Generation); err != nil {
		log.Printf("initial heartbeat: %v", err)
	}
	heartbeatDone := make(chan struct{})
	go heartbeatLoop(ctx, client, *serviceID, *instanceID, reg.Generation, heartbeatDone)
	// Cleanup on shutdown: stop the heartbeat goroutine (and wait for it to
	// exit), then unsubscribe and deregister with a bounded, fresh context so
	// the cleanup is not cancelled by the shutdown signal itself. Registering
	// this immediately means every post-registration exit path — including a
	// failed subscription — unsubscribes and deregisters.
	defer func() {
		stop()          // cancel ctx -> heartbeat goroutine exits
		<-heartbeatDone // wait until no example goroutine remains
		shutdownCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		if _, err := client.Unsubscribe(shutdownCtx, *serviceID, *instanceID, *topic); err != nil {
			log.Printf("unsubscribe failed (the server will clean up on deregistration): %v", err)
		} else {
			log.Printf("unsubscribed from %q", *topic)
		}
		if _, err := client.Deregister(shutdownCtx, *serviceID, *instanceID, reg.Generation); err != nil {
			log.Printf("deregistration failed (the instance may already be gone): %v", err)
		} else {
			log.Printf("deregistered")
		}
	}()

	// Subscribe AFTER registration — the server validates the instance first.
	sub, err := client.Subscribe(ctx, *serviceID, *instanceID, *topic)
	if err != nil {
		log.Printf("subscription to %q failed: %v — shutting down (cleanup defer will unsubscribe and deregister)", *topic, err)
		return
	}
	log.Printf("subscribed to topic %q (status=%s)", sub.Topic, sub.Status)

	// Receive loop. Poll is a long-poll: it returns when an event arrives or
	// the window elapses. A 408 "timeout" is the normal, expected outcome.
	for {
		env, err := client.Poll(ctx, *serviceID, *instanceID, *pollWindow)
		if err != nil {
			if ctx.Err() != nil {
				return // signal received — normal shutdown
			}
			var apiErr *sdk.APIError
			if errors.As(err, &apiErr) && apiErr.Code == "timeout" {
				continue // idle window — normal
			}
			log.Printf("poll error: %v", err)
			time.Sleep(250 * time.Millisecond) // avoid a tight spin on transient failures
			continue
		}

		if env.Type != sdk.TypeEvent {
			log.Printf("unexpected message type %q (expected %q) — skipping", env.Type, sdk.TypeEvent)
			continue
		}

		payload, err := parsePayload(env.Payload)
		if err != nil {
			log.Printf("could not parse payload for message %s: %v", env.MessageID, err)
			continue
		}
		// Note: receiving the event means it was delivered to this instance's
		// queue — NOT that it has been durably processed.
		log.Printf("event received %s (topic=%s source=%s): %s — %s", env.MessageID, env.Topic, env.Source, payload.Event, payload.Message)
	}
}

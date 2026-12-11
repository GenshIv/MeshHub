// Command worker is the shared-receive side of Example C (combined
// request/response + pub/sub).
//
// A single instance registers with MeshHub, subscribes to a topic, and then runs
// ONE receive loop that handles both patterns at once:
//
//   - Type=request (from client): parse the task payload, "process" it, and
//     deliver a correlated response — request/response inside the same process.
//   - Type=event   (from publisher events on the topic): parse the event payload
//     and log it — pub/sub inside the same process.
//
// No broker, no workflow engine: both message types arrive in the same per-instance
// queue, distinguished by their Type field. It demonstrates:
//
//   - registration and subscription lifecycle
//   - long polling as the single receive loop for two message types
//   - request correlation and response delivery
//   - graceful shutdown with unsubscribe + deregistration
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

// TaskPayload is the business payload of a request task. It is an application
// type — not a MeshHub protocol structure.
type TaskPayload struct {
	Task string `json:"task"`
}

// TaskResultPayload is the business payload of the correlated response.
type TaskResultPayload struct {
	Task   string `json:"task"`
	Result string `json:"result"`
}

// EventPayload is the business payload of a topic event.
type EventPayload struct {
	Event   string `json:"event"`
	Message string `json:"message"`
}

func newRegistry(obj interface{}) *sj.Registry {
	reg := sj.BuildRegistry(reflect.TypeOf(obj))
	if reg.Err() != nil {
		panic("failed to build payload registry: " + reg.Err().Error())
	}
	return reg
}

var (
	taskRegistry       = newRegistry(TaskPayload{})
	taskResultRegistry = newRegistry(TaskResultPayload{})
	eventRegistry      = newRegistry(EventPayload{})
)

func marshalTask(p TaskPayload) []byte {
	buf := make([]byte, 0, 256)
	return sj.Marshal(&p, taskRegistry, buf)
}

func marshalTaskResult(p TaskResultPayload) []byte {
	buf := make([]byte, 0, 256)
	return sj.Marshal(&p, taskResultRegistry, buf)
}

func parsePayload[T any](data []byte, reg *sj.Registry) (*T, error) {
	p := new(T)
	if err := sj.ParseObject(data, reg, unsafe.Pointer(p)); err != nil {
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
	defaultServiceID := envOr("MESHUB_SERVICE_ID", "worker")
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

	log.SetPrefix("[worker] ")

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
		Name:       "combined-worker",
		Version:    "1.0.0",
		Methods:    []string{"process-task"},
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

	// Subscribe to the topic AFTER registration — the server validates the instance first.
	sub, err := client.Subscribe(ctx, *serviceID, *instanceID, *topic)
	if err != nil {
		log.Printf("subscription to %q failed: %v — shutting down (cleanup defer will unsubscribe and deregister)", *topic, err)
		return
	}
	log.Printf("subscribed to topic %q (status=%s)", sub.Topic, sub.Status)

	// One receive loop. Both request and event envelopes arrive in the same
	// per-instance queue; the Type field distinguishes them.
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

		switch env.Type {
		case sdk.TypeRequest:
			// Request/response pattern inside the same process.
			task, err := parsePayload[TaskPayload](env.Payload, taskRegistry)
			if err != nil {
				log.Printf("could not parse task payload for message %s: %v", env.MessageID, err)
				continue
			}
			log.Printf("request %s (method=%s) from %s: task=%s", env.MessageID, env.Method, env.Source, task.Task)

			result := TaskResultPayload{
				Task:   task.Task,
				Result: fmt.Sprintf("processed by %s: %s", *serviceID, task.Task),
			}
			response := &sdk.MessageEnvelope{
				MessageID:   newID("msg"),
				ParentID:    env.MessageID,
				TraceID:     env.TraceID,
				Source:      *serviceID,
				Destination: env.Source,
				Method:      env.Method,
				Type:        sdk.TypeResponse,
				Timestamp:   time.Now().Unix(),
				Payload:     sdk.RawMessage(marshalTaskResult(result)),
			}
			if _, err := client.DeliverResponse(ctx, response); err != nil {
				log.Printf("could not deliver response for %s: %v", env.MessageID, err)
				continue
			}
			log.Printf("delivered response for %s (to %s)", env.MessageID, env.Source)

		case sdk.TypeEvent:
			// Pub/sub pattern inside the same process.
			event, err := parsePayload[EventPayload](env.Payload, eventRegistry)
			if err != nil {
				log.Printf("could not parse event payload for message %s: %v", env.MessageID, err)
				continue
			}
			// Note: receiving the event means it was delivered to this instance's
			// queue — NOT that it has been durably processed.
			log.Printf("event %s (topic=%s source=%s): %s — %s", env.MessageID, env.Topic, env.Source, event.Event, event.Message)

		default:
			log.Printf("unexpected message type %q — skipping", env.Type)
		}
	}
}

// Command worker is the shared-receive side of Example C (combined
// request/response + pub/sub).
//
// A single instance registers with MeshHub, subscribes to a topic, and serves
// BOTH patterns from the same process:
//
//   - Type=request (from client): MeshHub pushes the request to this
//     instance's registered address; the SDK push handler parses the task
//     payload, "processes" it, and the business response IS the push call's
//     HTTP response — no polling, no separate response leg.
//   - Type=event   (from publisher events on the topic): parsed from the
//     per-instance event queue via long polling and logged — pub/sub inside
//     the same process.
//
// It demonstrates:
//
//   - registration with the push Address and subscription lifecycle
//   - sdk.PushHandler for request/response alongside the event poll loop
//   - graceful shutdown with unsubscribe + deregistration
//
// It is a deliberately small, readable reference — not a framework.
package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"log"
	"net/http"
	"net/url"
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
		pollWindow = flag.Duration("poll-timeout", time.Second, "Long-poll window for each event receive attempt")
		// address is advertised to the hub as the push target for requests:
		// the hub POSTs every routed request to <address> + sdk.PushPath.
		address = flag.String("address", envOr("MESHUB_ADDRESS_ADVERTISE", "http://localhost:9093"), "Address MeshHub should push requests to (reachable from the hub)")
	)
	flag.Parse()

	log.SetPrefix("[worker] ")

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	// The push server for request/response traffic: one route, the SDK
	// handler. Events do NOT arrive here — they are polled from the queue.
	u, err := url.Parse(*address)
	if err != nil || u.Port() == "" {
		log.Fatalf("configuration error: -address must be a URL with a port (e.g. http://localhost:9093): %v", err)
	}
	mux := http.NewServeMux()
	mux.Handle(sdk.PushPath, sdk.PushHandler(*serviceID, taskHandler(*serviceID)))
	srv := &http.Server{Addr: ":" + u.Port(), Handler: mux}
	go func() {
		if err := srv.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
			log.Fatalf("push server failed: %v", err)
		}
	}()
	log.Printf("push server listening on :%s at %s", u.Port(), *address)

	opts := []sdk.Option{}
	if *credential != "" {
		opts = append(opts, sdk.WithCredential(*credential))
	}
	client, err := sdk.NewClient(*baseURL, opts...)
	if err != nil {
		log.Fatalf("configuration error: %v", err)
	}

	// Register with the push Address so the hub can deliver requests here.
	reg, err := client.Register(ctx, sdk.RegisterRequest{
		ServiceID:  *serviceID,
		InstanceID: *instanceID,
		Name:       "combined-worker",
		Version:    "1.0.0",
		Address:    *address,
		Methods:    []string{"process-task"},
	})
	if err != nil {
		log.Fatalf("registration failed: %v", err)
	}
	log.Printf("registered as %s/%s (generation %d, address %s)", reg.ServiceID, reg.InstanceID, reg.Generation, *address)

	// Registration marks the instance "registered" — NOT "healthy". The server
	// only routes to and pushes to healthy instances, and marks instances
	// unhealthy when the heartbeat goes stale (30s timeout). Heartbeat now and
	// on a cadence to keep the instance healthy.
	if _, err := client.Heartbeat(ctx, *serviceID, *instanceID, reg.Generation); err != nil {
		log.Printf("initial heartbeat: %v", err)
	}
	heartbeatDone := make(chan struct{})
	go heartbeatLoop(ctx, client, *serviceID, *instanceID, reg.Generation, heartbeatDone)

	// Subscribe to the topic AFTER registration — the server validates the instance first.
	sub, err := client.Subscribe(ctx, *serviceID, *instanceID, *topic)
	if err != nil {
		log.Printf("subscription to %q failed: %v — shutting down", *topic, err)
	} else {
		log.Printf("subscribed to topic %q (status=%s)", sub.Topic, sub.Status)

		// The event receive loop. Requests never arrive here — they are pushed
		// to the address above — so the queue only carries topic events. A 408
		// "timeout" is the normal, expected outcome of an idle window.
		for {
			env, err := client.Poll(ctx, *serviceID, *instanceID, *pollWindow)
			if err != nil {
				if ctx.Err() != nil {
					break // signal received — normal shutdown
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
				log.Printf("unexpected message type %q on the event queue — skipping", env.Type)
				continue
			}
			event, err := parsePayload[EventPayload](env.Payload, eventRegistry)
			if err != nil {
				log.Printf("could not parse event payload for message %s: %v", env.MessageID, err)
				continue
			}
			// Note: receiving the event means it was delivered to this instance's
			// queue — NOT that it has been durably processed.
			log.Printf("event %s (topic=%s source=%s): %s — %s", env.MessageID, env.Topic, env.Source, event.Event, event.Message)
		}
	}

	// Cleanup: stop the heartbeat goroutine (and wait for it to exit), then
	// unsubscribe and deregister with a bounded, fresh context so the cleanup
	// is not cancelled by the shutdown signal itself, then stop new pushes.
	// Deregister goes first so the hub stops routing here before the server
	// shuts down.
	stop()
	<-heartbeatDone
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
	if err := srv.Shutdown(shutdownCtx); err != nil {
		log.Printf("push server shutdown: %v", err)
	}
}

// taskHandler is the application logic for pushed requests: parse the task,
// "process" it, return the result payload. Returning an error fails the
// exchange (the hub reports a delivery failure to the sender).
func taskHandler(serviceID string) sdk.RequestHandler {
	return func(ctx context.Context, req *sdk.IncomingRequest) (sdk.RawMessage, error) {
		task, err := parsePayload[TaskPayload](req.Payload, taskRegistry)
		if err != nil {
			return nil, fmt.Errorf("parse task payload: %w", err)
		}
		log.Printf("request %s (method=%s) from %s: task=%s", req.MessageID, req.Method, req.Source, task.Task)

		result := TaskResultPayload{
			Task:   task.Task,
			Result: fmt.Sprintf("processed by %s: %s", serviceID, task.Task),
		}
		log.Printf("responding to %s (to %s)", req.MessageID, req.Source)
		return sdk.RawMessage(marshalTaskResult(result)), nil
	}
}

// Command client is the source side of Example C (combined request/response + pub/sub).
//
// It registers itself with MeshHub, then alternates between the two patterns
// in a single bounded run: publish an event and send a request, per iteration.
// It demonstrates:
//
//   - request/response (SendRequest) and pub/sub (Publish) side by side
//   - SendRequest with a bounded per-request context
//   - partial publication (206) and publish failure (500) as reportable outcomes
//   - registration/deregistration lifecycle
//   - graceful shutdown on SIGINT/SIGTERM
//
// The examples do not introduce a broker or a workflow engine — the two
// patterns coexist because both are plain SDK calls over the same MeshHub instance.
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
	"unsafe"

	sj "github.com/GenshIv/silentjson/v2"
	sdk "meshhub/sdk/go"
)

// TaskPayload is the business payload of a request task.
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

func marshalEvent(p EventPayload) []byte {
	buf := make([]byte, 0, 256)
	return sj.Marshal(&p, eventRegistry, buf)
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

func main() {
	os.Exit(run())
}

func run() int {
	defaultServiceID := envOr("MESHUB_SERVICE_ID", "client")
	defaultInstanceID := envOr("MESHUB_INSTANCE_ID", defaultServiceID+"-1")

	var (
		baseURL     = flag.String("base-url", envOr("MESHUB_BASE_URL", "http://localhost:8080"), "MeshHub base URL")
		serviceID   = flag.String("service-id", defaultServiceID, "Service ID to register as")
		instanceID  = flag.String("instance-id", defaultInstanceID, "Instance ID to register as")
		destination = flag.String("destination", "worker", "Service ID of the worker to send requests to")
		topic       = flag.String("topic", "events", "Topic to publish events to")
		credential  = flag.String("credential", os.Getenv("MESHUB_CREDENTIAL"), "Bearer credential for protected deployments (omit for observe mode)")
		count       = flag.Int("count", 2, "Number of request/response + event rounds to perform")
		timeout     = flag.Duration("request-timeout", 10*time.Second, "Maximum time to wait for each response")
	)
	flag.Parse()

	log.SetPrefix("[client] ")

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
		Name:       "combined-client",
		Version:    "1.0.0",
		Methods:    []string{"process-task"},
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
			log.Printf("interrupted after %d/%d rounds", i-1, *count)
			break
		}

		// --- Pub/sub: publish an event ---
		eventPayload := EventPayload{
			Event:   "task-submitted",
			Message: fmt.Sprintf("task %d/%d submitted by %s", i, *count, *serviceID),
		}
		event := &sdk.MessageEnvelope{
			MessageID: newID("evt"),
			TraceID:   newID("trace"),
			Source:    *serviceID,
			Type:      sdk.TypeEvent,
			Topic:     *topic,
			Timestamp: time.Now().Unix(),
			Payload:   sdk.RawMessage(marshalEvent(eventPayload)),
		}
		publishResult, err := client.Publish(ctx, event)
		if err != nil {
			failures++
			var apiErr *sdk.APIError
			if errors.As(err, &apiErr) {
				log.Printf("round %d: publish failed (HTTP %d, code %q): %s", i, apiErr.StatusCode, apiErr.Code, apiErr.Message)
			} else {
				log.Printf("round %d: publish transport failure: %v", i, err)
			}
		} else {
			if publishResult.Status == "publish_failed" {
				failures++
				log.Printf("round %d: publish_failed (no subscribers received): subscribers=%d delivered=%d failed=%d",
					i, publishResult.Subscribers, publishResult.Delivered, publishResult.Failed)
			} else {
				log.Printf("round %d: published (%s): subscribers=%d delivered=%d failed=%d",
					i, publishResult.Status, publishResult.Subscribers, publishResult.Delivered, publishResult.Failed)
				if publishResult.Failed > 0 {
					log.Printf("  partial delivery, detail: %s", strings.Join(publishResult.Errors, "; "))
				}
			}
		}

		// --- Request/response: send a task and wait for the result ---
		taskPayload := TaskPayload{Task: fmt.Sprintf("task-%d", i)}
		request := &sdk.MessageEnvelope{
			MessageID:   newID("req"),
			TraceID:     newID("trace"),
			Source:      *serviceID,
			Destination: *destination,
			Method:      "process-task",
			Type:        sdk.TypeRequest,
			Timestamp:   time.Now().Unix(),
			Payload:     sdk.RawMessage(marshalTask(taskPayload)),
		}

		requestCtx, cancel := context.WithTimeout(ctx, *timeout)
		start := time.Now()
		response, err := client.SendRequest(requestCtx, request)
		cancel()

		if err != nil {
			failures++
			if errors.Is(err, context.DeadlineExceeded) {
				log.Printf("round %d: request timed out after %s (destination %s did not answer)", i, *timeout, *destination)
			} else if errors.Is(err, context.Canceled) {
				log.Printf("round %d: request canceled", i)
			} else {
				var apiErr *sdk.APIError
				if errors.As(err, &apiErr) {
					log.Printf("round %d: request failed (HTTP %d, code %q): %s", i, apiErr.StatusCode, apiErr.Code, apiErr.Message)
				} else {
					log.Printf("round %d: request transport failure: %v", i, err)
				}
			}
		} else {
			result, parseErr := parsePayload[TaskResultPayload](response.Payload, taskResultRegistry)
			if parseErr != nil {
				failures++
				log.Printf("round %d: response received but payload could not be parsed: %v", i, parseErr)
			} else {
				log.Printf("round %d: response in %s from %s: task=%s result=%s",
					i, time.Since(start).Round(time.Millisecond), response.Source, result.Task, result.Result)
			}
		}

		if i < *count && ctx.Err() == nil {
			select {
			case <-ctx.Done():
			case <-time.After(250 * time.Millisecond):
			}
		}
	}

	if failures > 0 {
		log.Printf("%d operation(s) failed", failures)
		return 1
	}
	log.Printf("all %d rounds completed", *count)
	return 0
}

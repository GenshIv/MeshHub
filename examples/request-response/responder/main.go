// Command responder is the receiving side of Example A (request/response).
//
// It registers itself with MeshHub, waits for requests on its queue, replies
// to each one, and deregisters on shutdown. It demonstrates:
//
//   - registration on startup (generation captured for deregistration)
//   - long polling (Poll) with a short window as the receive loop
//   - a 408 "timeout" response from Poll as a normal, expected outcome
//   - request correlation (ParentID / TraceID / identity swap / Method)
//   - response delivery (DeliverResponse), including the race where the
//     requester has already given up (404 unknown_pending — logged, not fatal)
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
	"syscall"
	"time"
	"unsafe"

	sj "github.com/GenshIv/silentjson/v2"
	sdk "meshhub/sdk/go"
)

// EchoPayload is the business payload the responder passes around. It is an
// application type — not a MeshHub protocol structure.
type EchoPayload struct {
	Text string `json:"text"`
}

var echoRegistry = func() *sj.Registry {
	reg := sj.BuildRegistry(reflect.TypeOf(EchoPayload{}))
	if reg.Err() != nil {
		panic("failed to build payload registry: " + reg.Err().Error())
	}
	return reg
}()

func marshalPayload(p EchoPayload) []byte {
	buf := make([]byte, 0, 256)
	return sj.Marshal(&p, echoRegistry, buf)
}

func parsePayload(data []byte) (*EchoPayload, error) {
	p := new(EchoPayload)
	if err := sj.ParseObject(data, echoRegistry, unsafe.Pointer(p)); err != nil {
		return nil, err
	}
	return p, nil
}

// newID returns a unique-enough identifier for a message or a trace. It is not
// cryptographically security-relevant — only uniqueness is needed.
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
	defaultServiceID := envOr("MESHUB_SERVICE_ID", "echo-responder")
	defaultInstanceID := envOr("MESHUB_INSTANCE_ID", defaultServiceID+"-1")

	var (
		baseURL    = flag.String("base-url", envOr("MESHUB_BASE_URL", "http://localhost:8080"), "MeshHub base URL")
		serviceID  = flag.String("service-id", defaultServiceID, "Service ID to register as")
		instanceID = flag.String("instance-id", defaultInstanceID, "Instance ID to register as")
		credential = flag.String("credential", os.Getenv("MESHUB_CREDENTIAL"), "Bearer credential for protected deployments (omit for observe mode)")
		pollWindow = flag.Duration("poll-timeout", 2*time.Second, "Long-poll window for each receive attempt")
	)
	flag.Parse()

	log.SetPrefix("[responder] ")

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

	// Register and keep the server-assigned generation — it is the only handle
	// deregistration needs.
	reg, err := client.Register(ctx, sdk.RegisterRequest{
		ServiceID:  *serviceID,
		InstanceID: *instanceID,
		Name:       "echo-responder",
		Version:    "1.0.0",
		Methods:    []string{"echo"},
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
	// exit), then deregister with a bounded, fresh context so the cleanup is
	// not cancelled by the shutdown signal itself.
	defer func() {
		stop()          // cancel ctx -> heartbeat goroutine exits
		<-heartbeatDone // wait until no example goroutine remains
		shutdownCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		if _, err := client.Deregister(shutdownCtx, *serviceID, *instanceID, reg.Generation); err != nil {
			log.Printf("deregistration failed (the instance may already be gone): %v", err)
		} else {
			log.Printf("deregistered")
		}
	}()

	// The receive loop. Poll is a long-poll: it returns when a message arrives
	// or the window elapses. A 408 "timeout" with code "timeout" is the
	// normal, expected outcome of an idle window — it is NOT an error condition.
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

		if env.Type != sdk.TypeRequest {
			log.Printf("unexpected message type %q (expected %q) — skipping", env.Type, sdk.TypeRequest)
			continue
		}

		payload, err := parsePayload(env.Payload)
		if err != nil {
			log.Printf("could not parse payload for message %s: %v", env.MessageID, err)
			continue
		}
		log.Printf("received request %s (method=%s) from %s: %s", env.MessageID, env.Method, env.Source, payload.Text)

		// Build the response envelope. Correlation rules (mirroring the server):
		// ParentID/TraceID come from the request, Source/Destination are swapped,
		// Method is preserved, MessageID/Timestamp are fresh.
		responsePayload := EchoPayload{Text: fmt.Sprintf("echoed by %s: %s", *serviceID, payload.Text)}
		response := &sdk.MessageEnvelope{
			MessageID:   newID("msg"),
			ParentID:    env.MessageID,
			TraceID:     env.TraceID,
			Source:      *serviceID,
			Destination: env.Source,
			Method:      env.Method,
			Type:        sdk.TypeResponse,
			Timestamp:   time.Now().Unix(),
			Payload:     sdk.RawMessage(marshalPayload(responsePayload)),
		}

		if _, err := client.DeliverResponse(ctx, response); err != nil {
			// 404 unknown_pending is the expected race when the requester has
			// already given up — log it, keep listening.
			log.Printf("could not deliver response for %s: %v", env.MessageID, err)
			continue
		}
		log.Printf("delivered response for %s (to %s)", env.MessageID, env.Source)
	}
}

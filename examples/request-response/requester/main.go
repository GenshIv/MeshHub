// Command requester is the source side of Example A (request/response).
//
// It sends a bounded number of request/response exchanges to a responder
// service and prints each response as it arrives. It demonstrates:
//
//   - registration on startup (generation captured for deregistration)
//   - SendRequest with a bounded per-request context (deadline-aware)
//   - structured request/response correlation (ParentID/TraceID)
//   - graceful shutdown on SIGINT/SIGTERM with deregistration
//   - honest failure reporting: an unavailable destination or a deadline is
//     reported to the operator and reflected in the exit code — nothing is
//     silently retried or hidden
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

// EchoPayload is the business payload exchanged with the responder. It is an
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
	defaultServiceID := envOr("MESHUB_SERVICE_ID", "echo-requester")
	defaultInstanceID := envOr("MESHUB_INSTANCE_ID", defaultServiceID+"-1")

	var (
		baseURL      = flag.String("base-url", envOr("MESHUB_BASE_URL", "http://localhost:8080"), "MeshHub base URL")
		serviceID    = flag.String("service-id", defaultServiceID, "Service ID to register as")
		instanceID   = flag.String("instance-id", defaultInstanceID, "Instance ID to register as")
		credential   = flag.String("credential", os.Getenv("MESHUB_CREDENTIAL"), "Bearer credential for protected deployments (omit for observe mode)")
		destination  = flag.String("destination", "echo-responder", "Service ID of the responder to send requests to")
		method       = flag.String("method", "echo", "Method name of the request")
		payloadText  = flag.String("text", "hello from the requester", "Payload text to send")
		count        = flag.Int("count", 3, "Number of request/response exchanges to perform")
		timeout      = flag.Duration("request-timeout", 10*time.Second, "Maximum time to wait for each response")
		interRequest = flag.Duration("interval", 500*time.Millisecond, "Pause between request/response exchanges")
	)
	flag.Parse()

	log.SetPrefix("[requester] ")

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
		Name:       "echo-requester",
		Version:    "1.0.0",
		Methods:    []string{*method},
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
			log.Printf("interrupted after %d/%d requests", i-1, *count)
			break
		}

		payload := EchoPayload{Text: fmt.Sprintf("%s (request %d/%d)", *payloadText, i, *count)}
		request := &sdk.MessageEnvelope{
			MessageID:   newID("req"),
			TraceID:     newID("trace"),
			Source:      *serviceID,
			Destination: *destination,
			Method:      *method,
			Type:        sdk.TypeRequest,
			Timestamp:   time.Now().Unix(),
			Payload:     sdk.RawMessage(marshalPayload(payload)),
		}

		// SendRequest blocks until the response arrives or the deadline
		// expires — the context is the only timeout mechanism.
		requestCtx, cancel := context.WithTimeout(ctx, *timeout)
		start := time.Now()
		response, err := client.SendRequest(requestCtx, request)
		cancel()

		if err != nil {
			// Report honestly. Three typical cases:
			//   - TransportError (connection refused): the hub itself is unreachable
			//   - APIError 500 internal_error: the destination is unreachable or broken
			//   - context.DeadlineExceeded / Canceled: response never arrived in time
			failures++
			if errors.Is(err, context.DeadlineExceeded) {
				log.Printf("request %d: timed out after %s (destination %s did not answer)", i, *timeout, *destination)
			} else if errors.Is(err, context.Canceled) {
				log.Printf("request %d: canceled", i)
			} else {
				var apiErr *sdk.APIError
				if errors.As(err, &apiErr) {
					log.Printf("request %d: failed (HTTP %d, code %q): %s", i, apiErr.StatusCode, apiErr.Code, apiErr.Message)
				} else {
					log.Printf("request %d: transport failure: %v", i, err)
				}
			}
			log.Printf("request %d: NOT delivered", i)
		} else {
			respPayload, parseErr := parsePayload(response.Payload)
			if parseErr != nil {
				log.Printf("request %d: got response but payload could not be parsed: %v", i, parseErr)
				failures++
			} else {
				log.Printf("request %d: response in %s from %s: %s (parent=%s trace=%s)",
					i, time.Since(start).Round(time.Millisecond), response.Source, respPayload.Text, response.ParentID, response.TraceID)
			}
		}

		if i < *count && ctx.Err() == nil {
			select {
			case <-ctx.Done():
			case <-time.After(*interRequest):
			}
		}
	}

	if failures > 0 {
		log.Printf("%d/%d request(s) failed", failures, *count)
		return 1
	}
	log.Printf("all %d request(s) delivered", *count)
	return 0
}

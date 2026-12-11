// Command responder is the receiving side of Example A (request/response).
//
// It registers itself with MeshHub — advertising the address requests are
// pushed to — serves the SDK push handler on that address, and deregisters
// on shutdown. It demonstrates:
//
//   - registration with the push Address (the hub delivers requests there)
//   - sdk.PushHandler: one synchronous HTTP call carries the request in and
//     the business response out — no polling, no separate response leg
//   - correlation for observability (ParentID / TraceID echo, done by the SDK)
//   - graceful shutdown on SIGINT/SIGTERM: deregister first (the hub stops
//     routing new requests here), then stop the HTTP server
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
		// address is advertised to the hub as the push target: the hub POSTs
		// every routed request to <address> + sdk.PushPath. It must be
		// reachable from the hub.
		address = flag.String("address", envOr("MESHUB_ADDRESS_ADVERTISE", "http://localhost:9092"), "Address MeshHub should push requests to (reachable from the hub)")
	)
	flag.Parse()

	log.SetPrefix("[responder] ")

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	// The push server: one route, the SDK handler. The listen port is taken
	// from the advertised address; the server binds all interfaces.
	u, err := url.Parse(*address)
	if err != nil || u.Port() == "" {
		log.Fatalf("configuration error: -address must be a URL with a port (e.g. http://localhost:9092): %v", err)
	}
	mux := http.NewServeMux()
	mux.Handle(sdk.PushPath, sdk.PushHandler(*serviceID, echoHandler(*serviceID)))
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

	// Register and keep the server-assigned generation — it is the only handle
	// deregistration needs. The Address is what makes this instance a valid
	// push target for request traffic.
	reg, err := client.Register(ctx, sdk.RegisterRequest{
		ServiceID:  *serviceID,
		InstanceID: *instanceID,
		Name:       "echo-responder",
		Version:    "1.0.0",
		Address:    *address,
		Methods:    []string{"echo"},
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

	// Wait for the shutdown signal.
	<-ctx.Done()
	stop()

	// Cleanup: stop the heartbeat goroutine (and wait for it to exit), then
	// deregister with a bounded, fresh context so the cleanup is not cancelled
	// by the shutdown signal itself, then stop accepting new pushes. Deregister
	// goes first so the hub stops routing here before the server shuts down.
	<-heartbeatDone
	shutdownCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if _, err := client.Deregister(shutdownCtx, *serviceID, *instanceID, reg.Generation); err != nil {
		log.Printf("deregistration failed (the instance may already be gone): %v", err)
	} else {
		log.Printf("deregistered")
	}
	if err := srv.Shutdown(shutdownCtx); err != nil {
		log.Printf("push server shutdown: %v", err)
	}
}

// echoHandler is the application logic: parse the payload, echo it back.
// Returning an error fails the exchange (the hub reports a delivery failure
// to the sender) — business failures would instead travel in the payload.
func echoHandler(serviceID string) sdk.RequestHandler {
	return func(ctx context.Context, req *sdk.IncomingRequest) (sdk.RawMessage, error) {
		payload, err := parsePayload(req.Payload)
		if err != nil {
			return nil, fmt.Errorf("parse payload: %w", err)
		}
		log.Printf("received request %s (method=%s) from %s: %s", req.MessageID, req.Method, req.Source, payload.Text)

		response := EchoPayload{Text: fmt.Sprintf("echoed by %s: %s", serviceID, payload.Text)}
		log.Printf("responding to %s (to %s)", req.MessageID, req.Source)
		return sdk.RawMessage(marshalPayload(response)), nil
	}
}

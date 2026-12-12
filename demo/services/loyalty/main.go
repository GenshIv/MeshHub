// Command loyalty is a demo microservice for the MeshHub visualization demo.
//
// It provides customer loyalty points. Like every demo service it is an
// ordinary standalone HTTP application: it registers with MeshHub, serves
// the SDK push handler, and answers inside the push call. Its point
// calculation is a deterministic demo rule — no external systems involved.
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
	"syscall"
	"time"

	"meshhub/demo/internal/meshsvc"
	sdk "meshhub/sdk/go"
)

// --- application types -------------------------------------------------------

// PointsRequest is the payload Shop sends with method "get_points".
type PointsRequest struct {
	CustomerID string `json:"customer_id"`
}

// PointsInfo is the payload Loyalty answers with.
type PointsInfo struct {
	CustomerID string `json:"customer_id"`
	Points     int64  `json:"points"`
	Tier       string `json:"tier"`
}

func envOr(key, fallback string) string {
	if v := os.Getenv(key); v != "" {
		return v
	}
	return fallback
}

// demoPoints is a deterministic demo rule, not a real loyalty program.
func demoPoints(customerID string) PointsInfo {
	var sum int64
	for _, c := range customerID {
		sum += int64(c)
	}
	points := 1000 + (sum*7)%4000
	tier := "bronze"
	switch {
	case points >= 4000:
		tier = "gold"
	case points >= 2500:
		tier = "silver"
	}
	return PointsInfo{CustomerID: customerID, Points: points, Tier: tier}
}

func main() {
	var (
		baseURL    = flag.String("base-url", envOr("MESHUB_BASE_URL", "http://127.0.0.1:8080"), "MeshHub base URL")
		serviceID  = flag.String("service-id", envOr("MESHUB_SERVICE_ID", "loyalty"), "Service ID to register as")
		instanceID = flag.String("instance-id", envOr("MESHUB_INSTANCE_ID", *serviceID+"-1"), "Instance ID to register as")
		address    = flag.String("address", envOr("MESHUB_ADDRESS_ADVERTISE", "http://127.0.0.1:9104"), "Address MeshHub pushes requests to")
		credential = flag.String("credential", os.Getenv("MESHUB_CREDENTIAL"), "Bearer credential (empty for observe mode)")
	)
	flag.Parse()
	log.SetPrefix("[loyalty] ")

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	u, err := url.Parse(*address)
	if err != nil || u.Port() == "" {
		log.Fatalf("configuration error: -address must be a URL with a port (e.g. http://127.0.0.1:9104): %v", err)
	}

	mux := http.NewServeMux()
	mux.Handle(sdk.PushPath, sdk.PushHandler(*serviceID, pointsHandler()))
	srv := &http.Server{Addr: ":" + u.Port(), Handler: mux}
	go func() {
		if err := srv.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
			log.Fatalf("push server failed: %v", err)
		}
	}()
	log.Printf("listening on :%s (advertised as %s)", u.Port(), *address)

	inst, err := meshsvc.Start(ctx, meshsvc.ServiceConfig{
		BaseURL:    *baseURL,
		ServiceID:  *serviceID,
		InstanceID: *instanceID,
		Name:       "loyalty",
		Version:    "1.0.0",
		Address:    *address,
		Methods:    []string{"get_points"},
		Credential: *credential,
	})
	if err != nil {
		log.Fatalf("registration failed: %v", err)
	}
	log.Printf("registered as %s/%s (generation %d)", inst.ServiceID, inst.InstanceID, inst.Generation)

	<-ctx.Done()
	stop()

	shutdownCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if err := inst.Shutdown(shutdownCtx); err != nil {
		log.Printf("deregistration failed (the instance may already be gone): %v", err)
	} else {
		log.Printf("deregistered")
	}
	if err := srv.Shutdown(shutdownCtx); err != nil {
		log.Printf("push server shutdown: %v", err)
	}
}

func pointsHandler() sdk.RequestHandler {
	return func(ctx context.Context, req *sdk.IncomingRequest) (sdk.RawMessage, error) {
		if req.Method != "get_points" {
			return nil, fmt.Errorf("loyalty: unknown method %q", req.Method)
		}
		in, err := meshsvc.ParsePayload[PointsRequest](req.Payload)
		if err != nil {
			return nil, fmt.Errorf("parse payload: %w", err)
		}
		info := demoPoints(in.CustomerID)
		log.Printf("serving %d points (%s) for %s to %s (trace %s)", info.Points, info.Tier, in.CustomerID, req.Source, req.TraceID)
		return meshsvc.MarshalPayload(info)
	}
}
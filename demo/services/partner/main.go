// Command partner simulates an external API of another organization for the
// MeshHub visualization demo.
//
// Semantically it belongs to a third party; technically it is an ordinary
// standalone HTTP application that registers with the same MeshHub and
// answers through the SDK push handler — exactly like an internal service.
// That is the point of the demo: MeshHub does not care whose service it is.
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
	"strings"
	"syscall"
	"time"

	"meshhub/demo/internal/meshsvc"
	sdk "meshhub/sdk/go"
)

// --- application types -------------------------------------------------------

// DeliveryRequest is the payload Catalog sends with method "check_delivery".
// Catalog is the caller: it asks the external partner about delivery for a
// product from its warehouse — the second hop of the chain
// Shop → Catalog → Partner API, with Shop's TraceID propagated through both
// hops.
type DeliveryRequest struct {
	ProductID string `json:"product_id"`
	Warehouse string `json:"warehouse"`
}

// DeliveryInfo is the payload the partner API answers with.
type DeliveryInfo struct {
	ProductID    string `json:"product_id"`
	Carrier      string `json:"carrier"`
	DeliveryDays int    `json:"delivery_days"`
	Zone         string `json:"zone"`
}

func envOr(key, fallback string) string {
	if v := os.Getenv(key); v != "" {
		return v
	}
	return fallback
}

// demoDelivery is a deterministic demo rule, not a real carrier integration:
// days derive from the product and warehouse, the zone from the warehouse
// prefix (MSK-1 → MSK, SPB-1 → SPB).
func demoDelivery(productID, warehouse string) DeliveryInfo {
	var sum int64
	for _, c := range productID + warehouse {
		sum += int64(c)
	}
	zone := "MSK"
	if prefix := strings.SplitN(warehouse, "-", 2); prefix[0] != "" {
		zone = strings.ToUpper(prefix[0])
	}
	return DeliveryInfo{
		ProductID:    productID,
		Carrier:      "partner-express",
		DeliveryDays: 2 + int(sum%4),
		Zone:         zone,
	}
}

func main() {
	var (
		baseURL    = flag.String("base-url", envOr("MESHUB_BASE_URL", "http://127.0.0.1:8080"), "MeshHub base URL")
		serviceID  = flag.String("service-id", envOr("MESHUB_SERVICE_ID", "partner-api"), "Service ID to register as")
		instanceID = flag.String("instance-id", envOr("MESHUB_INSTANCE_ID", *serviceID+"-1"), "Instance ID to register as")
		address    = flag.String("address", envOr("MESHUB_ADDRESS_ADVERTISE", "http://127.0.0.1:9105"), "Address MeshHub pushes requests to")
		credential = flag.String("credential", os.Getenv("MESHUB_CREDENTIAL"), "Bearer credential (empty for observe mode)")
	)
	flag.Parse()
	log.SetPrefix("[partner-api] ")

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	u, err := url.Parse(*address)
	if err != nil || u.Port() == "" {
		log.Fatalf("configuration error: -address must be a URL with a port (e.g. http://127.0.0.1:9105): %v", err)
	}

	mux := http.NewServeMux()
	mux.Handle(sdk.PushPath, sdk.PushHandler(*serviceID, deliveryHandler()))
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
		Name:       "partner-api",
		Version:    "1.0.0",
		Address:    *address,
		Methods:    []string{"check_delivery"},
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

func deliveryHandler() sdk.RequestHandler {
	return func(ctx context.Context, req *sdk.IncomingRequest) (sdk.RawMessage, error) {
		if req.Method != "check_delivery" {
			return nil, fmt.Errorf("partner-api: unknown method %q", req.Method)
		}
		in, err := meshsvc.ParsePayload[DeliveryRequest](req.Payload)
		if err != nil {
			return nil, fmt.Errorf("parse payload: %w", err)
		}
		info := demoDelivery(in.ProductID, in.Warehouse)
		log.Printf("serving delivery estimate (%d days, zone %s) for %s to %s (trace %s)", info.DeliveryDays, info.Zone, in.ProductID, req.Source, req.TraceID)
		return meshsvc.MarshalPayload(info)
	}
}
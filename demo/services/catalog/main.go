// Command catalog is a demo microservice for the MeshHub visualization demo.
//
// It is an ordinary standalone HTTP application: it registers itself with
// MeshHub (advertising the address requests are pushed to), serves the SDK
// push handler on that address, and answers each request inside that same
// push call. Its business data is a small static product list — the service
// knows nothing about MeshHub beyond registration and the push handler.
//
// Catalog is also the middle hop of a real call chain: while serving
// get_product it asks the external Partner API about the product's delivery
// — another genuine mesh call through MeshHub, with the incoming TraceID
// propagated and ParentID linked to the incoming message. The whole chain
// Shop → Catalog → Partner API therefore lands in a single TraceID.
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

// --- application types (business payloads, not MeshHub protocol structures) ---

// ProductRequest is the payload Shop sends with method "get_product".
type ProductRequest struct {
	ProductID string `json:"product_id"`
}

// Product is the payload Catalog answers with.
type Product struct {
	ProductID  string `json:"product_id"`
	Name       string `json:"name"`
	PriceCents int64  `json:"price_cents"`
	InStock    bool   `json:"in_stock"`
	Warehouse  string `json:"warehouse"`
	// Delivery info Catalog obtains from the external Partner API through
	// MeshHub (the chain hop Shop → Catalog → Partner API, same TraceID).
	// Zero-valued for products that are not in the catalog list.
	Carrier      string `json:"carrier,omitempty"`
	DeliveryDays int    `json:"delivery_days,omitempty"`
	Zone         string `json:"zone,omitempty"`
}

// DeliveryQuery is Catalog's client-side view of the Partner API contract —
// the payload Catalog sends with method "check_delivery".
type DeliveryQuery struct {
	ProductID string `json:"product_id"`
	Warehouse string `json:"warehouse"`
}

// DeliveryInfo is Catalog's client-side view of the Partner API's answer.
type DeliveryInfo struct {
	ProductID    string `json:"product_id"`
	Carrier      string `json:"carrier"`
	DeliveryDays int    `json:"delivery_days"`
	Zone         string `json:"zone"`
}

// products is the demo catalog data: a few SKUs with fixed prices. An
// unknown SKU comes back with InStock=false — a business answer, not a
// transport failure.
var products = []Product{
	{ProductID: "sku-coffee-01", Name: "Coffee beans 'Atlas' 1kg", PriceCents: 129900, InStock: true, Warehouse: "MSK-1"},
	{ProductID: "sku-grinder-02", Name: "Coffee grinder 'Orbit'", PriceCents: 899000, InStock: true, Warehouse: "MSK-2"},
	{ProductID: "sku-cup-03", Name: "Ceramic cup 'Nord' 300ml", PriceCents: 149900, InStock: false, Warehouse: "SPB-1"},
}

func findProduct(id string) (Product, bool) {
	for _, p := range products {
		if p.ProductID == id {
			return p, true
		}
	}
	return Product{}, false
}

func envOr(key, fallback string) string {
	if v := os.Getenv(key); v != "" {
		return v
	}
	return fallback
}

func main() {
	var (
		baseURL    = flag.String("base-url", envOr("MESHUB_BASE_URL", "http://127.0.0.1:8080"), "MeshHub base URL")
		serviceID  = flag.String("service-id", envOr("MESHUB_SERVICE_ID", "catalog"), "Service ID to register as")
		instanceID = flag.String("instance-id", envOr("MESHUB_INSTANCE_ID", *serviceID+"-1"), "Instance ID to register as")
		address    = flag.String("address", envOr("MESHUB_ADDRESS_ADVERTISE", "http://127.0.0.1:9102"), "Address MeshHub pushes requests to")
		credential = flag.String("credential", os.Getenv("MESHUB_CREDENTIAL"), "Bearer credential (empty for observe mode)")
	)
	flag.Parse()
	log.SetPrefix("[catalog] ")

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	u, err := url.Parse(*address)
	if err != nil || u.Port() == "" {
		log.Fatalf("configuration error: -address must be a URL with a port (e.g. http://127.0.0.1:9102): %v", err)
	}

	// The push server: one route, the SDK handler. MeshHub POSTs every routed
	// request to <address>/meshhub/request and this call carries the business
	// answer back inline.
	//
	// The handler needs the SDK client, which meshsvc.Start creates during
	// registration. The server must listen before registration (a push can
	// arrive the moment an instance becomes healthy), so the handler closes
	// over a variable main assigns right after Start — pushes can only arrive
	// after registration, i.e. after the assignment.
	var inst *meshsvc.Instance
	mux := http.NewServeMux()
	mux.Handle(sdk.PushPath, sdk.PushHandler(*serviceID, getProductHandler(&inst)))
	srv := &http.Server{Addr: ":" + u.Port(), Handler: mux}
	go func() {
		if err := srv.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
			log.Fatalf("push server failed: %v", err)
		}
	}()
	log.Printf("listening on :%s (advertised as %s)", u.Port(), *address)

	// Register + keep healthy. Registration alone is not enough: only a
	// heartbeat makes an instance routable.
	inst, err = meshsvc.Start(ctx, meshsvc.ServiceConfig{
		BaseURL:    *baseURL,
		ServiceID:  *serviceID,
		InstanceID: *instanceID,
		Name:       "catalog",
		Version:    "1.0.0",
		Address:    *address,
		Methods:    []string{"get_product"},
		Credential: *credential,
	})
	if err != nil {
		log.Fatalf("registration failed: %v", err)
	}
	log.Printf("registered as %s/%s (generation %d)", inst.ServiceID, inst.InstanceID, inst.Generation)

	<-ctx.Done()
	stop()

	// Real shutdown: deregister first (MeshHub stops routing here), then stop
	// the server. This is what the demo's "stop service" action triggers.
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

// getProductHandler is the application logic: look the product up, ask the
// external Partner API about its delivery (a real second mesh call through
// MeshHub with the incoming TraceID propagated), and answer. Returning an
// error fails the exchange (MeshHub reports a delivery failure to the caller
// — no retries, nothing hidden); business outcomes travel in the payload
// instead.
func getProductHandler(instRef **meshsvc.Instance) sdk.RequestHandler {
	return func(ctx context.Context, req *sdk.IncomingRequest) (sdk.RawMessage, error) {
		if req.Method != "get_product" {
			return nil, fmt.Errorf("catalog: unknown method %q", req.Method)
		}
		in, err := meshsvc.ParsePayload[ProductRequest](req.Payload)
		if err != nil {
			return nil, fmt.Errorf("parse payload: %w", err)
		}
		p, ok := findProduct(in.ProductID)
		if !ok {
			log.Printf("product %q not in stock list (requested by %s, trace %s)", in.ProductID, req.Source, req.TraceID)
			return meshsvc.MarshalPayload(Product{ProductID: in.ProductID})
		}

		// Chain hop: Catalog itself asks the external Partner API about the
		// product's delivery, through MeshHub, propagating the incoming
		// TraceID and linking ParentID to the incoming message — so the whole
		// chain Shop → Catalog → Partner API lands in a single trace. Delivery
		// is required here: if the partner does not answer, the exchange fails
		// honestly; there is no fallback and nothing is hidden.
		inst := *instRef
		callCtx, cancel := context.WithTimeout(ctx, 5*time.Second)
		defer cancel()
		delivery, _, err := meshsvc.SendCall[DeliveryQuery, DeliveryInfo](callCtx, inst.Client, inst.ServiceID,
			req.TraceID, req.MessageID, "partner-api", "check_delivery",
			DeliveryQuery{ProductID: p.ProductID, Warehouse: p.Warehouse})
		if err != nil {
			return nil, fmt.Errorf("partner-api call failed: %w", err)
		}
		p.Carrier = delivery.Carrier
		p.DeliveryDays = delivery.DeliveryDays
		p.Zone = delivery.Zone
		log.Printf("serving %s (%d kopecks, delivery %s %d d., zone %s) to %s (trace %s)",
			p.ProductID, p.PriceCents, p.Carrier, p.DeliveryDays, p.Zone, req.Source, req.TraceID)
		return meshsvc.MarshalPayload(p)
	}
}
// Command shop is the main application microservice of the MeshHub demo.
//
// Shop is an ordinary standalone HTTP service and the entry point for client
// requests: a plain POST /orders endpoint. There is no BFF, gateway, or
// aggregator layer — Shop itself initiates every mesh call (Catalog, Loyalty,
// Payments) through MeshHub using the official SDK, waits for the answers,
// and builds the final HTTP response for the client.
//
// The real request path is:
//
//	Client → Shop → MeshHub → destination service → MeshHub → Shop → Client
//
// One leg is a chain: Catalog itself calls the external Partner API through
// MeshHub (propagating Shop's TraceID), so a single trace can contain
// Shop → Catalog → Partner API exchanges:
//
//	Client → Shop → MeshHub → Catalog → MeshHub → Partner API → … → Shop → Client
//
// MeshHub failures are reported honestly: no retries, no queues, no hidden
// fallbacks — MeshHub's delivery semantics are at-most-once by design.
package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"io"
	"log"
	"net/http"
	"os"
	"os/signal"
	"strings"
	"sync"
	"syscall"
	"time"

	"meshhub/demo/internal/meshsvc"
	sdk "meshhub/sdk/go"
)

// --- application types -------------------------------------------------------

// OrderRequest is the client's request body for POST /orders.
type OrderRequest struct {
	OrderID    string `json:"order_id"`
	CustomerID string `json:"customer_id"`
	ProductID  string `json:"product_id"`
	Quantity   int    `json:"quantity"`
}

// LegResult reports the transport outcome of one mesh call Shop made. It
// carries only facts MeshHub actually reported (HTTP status, error code) —
// nothing about the destination's internal processing, which MeshHub cannot
// know. DurationUs is Shop's own measurement of the full round trip through
// MeshHub (caller → hub → destination → hub → caller) in microseconds:
// MeshHub's records keep whole milliseconds, and local demo exchanges are
// faster than that.
type LegResult struct {
	Service    string `json:"service"`
	Method     string `json:"method"`
	OK         bool   `json:"ok"`
	HTTPStatus int    `json:"http_status,omitempty"`
	ErrorCode  string `json:"error_code,omitempty"`
	ErrorMsg   string `json:"error_msg,omitempty"`
	DurationUs int64  `json:"duration_us"`
	Summary    string `json:"summary,omitempty"`
}

// OrderResponse is Shop's final answer to the client.
type OrderResponse struct {
	OrderID      string      `json:"order_id"`
	Status       string      `json:"status"` // confirmed | confirmed_degraded | failed
	TraceID      string      `json:"trace_id"`
	TotalCents   int64       `json:"total_cents,omitempty"`
	Points       int64       `json:"points,omitempty"`
	Tier         string      `json:"tier,omitempty"`
	Carrier      string      `json:"carrier,omitempty"`
	DeliveryDays int         `json:"delivery_days,omitempty"`
	Warehouse    string      `json:"warehouse,omitempty"`
	Error        string      `json:"error,omitempty"`
	Legs         []LegResult `json:"legs"`
}

// ErrorResponse is Shop's error envelope for malformed client requests.
type ErrorResponse struct {
	Error   string `json:"error"`
	Message string `json:"message,omitempty"`
}

// Client-side contracts Shop consumes (Shop's own view of the other
// services' payloads — the same types each service defines for itself).
type CatalogRequest struct {
	ProductID string `json:"product_id"`
}

type CatalogProduct struct {
	ProductID  string `json:"product_id"`
	Name       string `json:"name"`
	PriceCents int64  `json:"price_cents"`
	InStock    bool   `json:"in_stock"`
	Warehouse  string `json:"warehouse"`
	// Delivery info Catalog itself obtained from the Partner API through
	// MeshHub (the chain hop Shop → Catalog → Partner API, same TraceID).
	Carrier      string `json:"carrier"`
	DeliveryDays int    `json:"delivery_days"`
	Zone         string `json:"zone"`
}

type LoyaltyRequest struct {
	CustomerID string `json:"customer_id"`
}

type LoyaltyInfo struct {
	CustomerID string `json:"customer_id"`
	Points     int64  `json:"points"`
	Tier       string `json:"tier"`
}

type PaymentRequest struct {
	OrderID     string `json:"order_id"`
	AmountCents int64  `json:"amount_cents"`
	Currency    string `json:"currency"`
}

type PaymentReceipt struct {
	TransactionID string `json:"transaction_id"`
	Status        string `json:"status"`
	AmountCents   int64  `json:"amount_cents"`
	Currency      string `json:"currency"`
	OrderID       string `json:"order_id"`
}

func envOr(key, fallback string) string {
	if v := os.Getenv(key); v != "" {
		return v
	}
	return fallback
}

// callMesh performs one real request/response exchange through MeshHub via
// meshsvc.SendCall (the call blocks while the hub pushes the request to the
// destination and the destination answers inside that same push), and reports
// the leg outcome: transport facts (HTTP status, error code) plus Shop's own
// microsecond-precision measurement of the full round trip.
//
// Shop's legs are the root of the chain: each carries the shared TraceID and
// no ParentID. The Catalog leg continues the chain — Catalog itself calls the
// Partner API with the same TraceID propagated.
func callMesh[Req, Resp any](client *sdk.Client, serviceID string, ctx context.Context, traceID, destination, method string, req Req) (Resp, LegResult) {
	var out Resp
	leg := LegResult{Service: destination, Method: method}

	// The context deadline is the only timeout mechanism MeshHub has — no
	// retries are added on top of it.
	callCtx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()

	resp, durUs, err := meshsvc.SendCall[Req, Resp](callCtx, client, serviceID, traceID, "", destination, method, req)
	leg.DurationUs = durUs
	if err != nil {
		var apiErr *sdk.APIError
		switch {
		case errors.As(err, &apiErr):
			leg.HTTPStatus = apiErr.StatusCode
			leg.ErrorCode = apiErr.Code
			leg.ErrorMsg = apiErr.Message
		case errors.Is(err, context.DeadlineExceeded):
			leg.ErrorCode = "deadline_exceeded"
			leg.ErrorMsg = "destination did not answer within 5s"
		default:
			leg.ErrorCode = "call_error"
			leg.ErrorMsg = err.Error()
		}
		return out, leg
	}
	leg.OK = true
	leg.HTTPStatus = 200
	return resp, leg
}

type shop struct {
	client    *sdk.Client
	serviceID string
}

func (s *shop) handleOrder(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		writeJSON(w, http.StatusMethodNotAllowed, ErrorResponse{Error: "method_not_allowed", Message: "use POST /orders"})
		return
	}
	body, err := io.ReadAll(http.MaxBytesReader(w, r.Body, 1<<20))
	if err != nil {
		writeJSON(w, http.StatusBadRequest, ErrorResponse{Error: "read_error", Message: err.Error()})
		return
	}
	req, err := meshsvc.ParsePayload[OrderRequest](body)
	if err != nil || req.OrderID == "" || req.CustomerID == "" || req.ProductID == "" || req.Quantity <= 0 {
		writeJSON(w, http.StatusBadRequest, ErrorResponse{Error: "invalid_order", Message: "order_id, customer_id, product_id and quantity > 0 are required"})
		return
	}

	traceID := meshsvc.NewID("trace")
	log.Printf("order %s accepted (customer %s, product %s x%d, trace %s)", req.OrderID, req.CustomerID, req.ProductID, req.Quantity, traceID)

	ctx := r.Context()
	legs := make([]LegResult, 0, 4)

	// Fan-out: product info (Catalog — which itself chains to the Partner API
	// through MeshHub) and loyalty points are two real concurrent mesh calls.
	// Each runs in its own goroutine; all are awaited even when one fails, so
	// the demo can show what happened to the other calls.
	var (
		wg         sync.WaitGroup
		product    CatalogProduct
		productLeg LegResult
		loyalty    LoyaltyInfo
		loyaltyLeg LegResult
	)
	wg.Add(2)
	go func() {
		defer wg.Done()
		product, productLeg = callMesh[CatalogRequest, CatalogProduct](s.client, s.serviceID, ctx, traceID, "catalog", "get_product", CatalogRequest{ProductID: req.ProductID})
	}()
	go func() {
		defer wg.Done()
		loyalty, loyaltyLeg = callMesh[LoyaltyRequest, LoyaltyInfo](s.client, s.serviceID, ctx, traceID, "loyalty", "get_points", LoyaltyRequest{CustomerID: req.CustomerID})
	}()
	wg.Wait()

	// Summaries are set BEFORE the append: LegResult is a value type, so
	// appending first would copy the zero-summary structs into the slice.
	if productLeg.OK {
		productLeg.Summary = fmt.Sprintf("%s — %d коп., склад %s, доставка %s %d дн. (зона %s)",
			product.Name, product.PriceCents, product.Warehouse, product.Carrier, product.DeliveryDays, product.Zone)
	}
	if loyaltyLeg.OK {
		loyaltyLeg.Summary = fmt.Sprintf("%d баллов, уровень %s", loyalty.Points, loyalty.Tier)
	}
	legs = append(legs, productLeg, loyaltyLeg)

	// Catalog is required: without it the order cannot be priced.
	if !productLeg.OK {
		log.Printf("order %s failed: catalog call failed (HTTP %d, code %q)", req.OrderID, productLeg.HTTPStatus, productLeg.ErrorCode)
		writeJSON(w, http.StatusBadGateway, OrderResponse{
			OrderID: req.OrderID,
			Status:  "failed",
			TraceID: traceID,
			Error:   fmt.Sprintf("catalog_unavailable (HTTP %d %s)", productLeg.HTTPStatus, productLeg.ErrorCode),
			Legs:    legs,
		})
		return
	}
	if !product.InStock || product.PriceCents <= 0 {
		log.Printf("order %s rejected: product %s unavailable", req.OrderID, req.ProductID)
		writeJSON(w, http.StatusUnprocessableEntity, OrderResponse{
			OrderID: req.OrderID,
			Status:  "failed",
			TraceID: traceID,
			Error:   "product_unavailable",
			Legs:    legs,
		})
		return
	}
	total := product.PriceCents * int64(req.Quantity)

	// Sequential step: the payment is charged only after the product is
	// confirmed. One more real mesh call through MeshHub.
	var (
		receipt    PaymentReceipt
		paymentLeg LegResult
	)
	receipt, paymentLeg = callMesh[PaymentRequest, PaymentReceipt](s.client, s.serviceID, ctx, traceID, "payments", "charge", PaymentRequest{OrderID: req.OrderID, AmountCents: total, Currency: "RUB"})
	if paymentLeg.OK {
		paymentLeg.Summary = fmt.Sprintf("txn %s, %s", receipt.TransactionID, receipt.Status)
	}
	legs = append(legs, paymentLeg)

	if !paymentLeg.OK {
		log.Printf("order %s failed: payment call failed (HTTP %d, code %q)", req.OrderID, paymentLeg.HTTPStatus, paymentLeg.ErrorCode)
		writeJSON(w, http.StatusBadGateway, OrderResponse{
			OrderID: req.OrderID,
			Status:  "failed",
			TraceID: traceID,
			Error:   fmt.Sprintf("payment_failed (HTTP %d %s)", paymentLeg.HTTPStatus, paymentLeg.ErrorCode),
			Legs:    legs,
		})
		return
	}

	// The optional leg (loyalty) that failed does not fail the order — it is
	// reported as degraded, honestly. Delivery info arrives with the product
	// (Catalog chained to the Partner API), so there is no separate partner
	// leg to degrade: if the chain broke, the catalog leg failed above.
	resp := OrderResponse{
		OrderID:      req.OrderID,
		Status:       "confirmed",
		TraceID:      traceID,
		TotalCents:   total,
		Warehouse:    product.Warehouse,
		Carrier:      product.Carrier,
		DeliveryDays: product.DeliveryDays,
		Legs:         legs,
	}
	degraded := make([]string, 0, 1)
	if loyaltyLeg.OK {
		resp.Points = loyalty.Points
		resp.Tier = loyalty.Tier
	} else {
		degraded = append(degraded, "loyalty")
	}
	if len(degraded) > 0 {
		resp.Status = "confirmed_degraded"
		resp.Error = "optional legs degraded: " + strings.Join(degraded, ", ")
	}

	log.Printf("order %s %s (total %d kopecks, trace %s)", req.OrderID, resp.Status, total, traceID)
	writeJSON(w, http.StatusOK, resp)
}

func (s *shop) handleHealth(w http.ResponseWriter, r *http.Request) {
	writeJSON(w, http.StatusOK, struct {
		Status string `json:"status"`
	}{Status: "ok"})
}

// writeJSON is generic on purpose: the concrete type must survive to
// SilentJSON, which marshals through a per-type registry (an `any` parameter
// would hand it a pointer-to-interface instead of a pointer-to-struct).
func writeJSON[T any](w http.ResponseWriter, status int, v T) {
	data, err := meshsvc.MarshalJSON(v)
	if err != nil {
		http.Error(w, "marshal failed", http.StatusInternalServerError)
		return
	}
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_, _ = w.Write(data)
}

func main() {
	var (
		baseURL    = flag.String("base-url", envOr("MESHUB_BASE_URL", "http://127.0.0.1:8080"), "MeshHub base URL")
		serviceID  = flag.String("service-id", envOr("MESHUB_SERVICE_ID", "shop"), "Service ID to register as")
		instanceID = flag.String("instance-id", envOr("MESHUB_INSTANCE_ID", *serviceID+"-1"), "Instance ID to register as")
		listen     = flag.String("listen", envOr("MESHUB_LISTEN", "127.0.0.1:9101"), "Address for client HTTP requests (POST /orders)")
		credential = flag.String("credential", os.Getenv("MESHUB_CREDENTIAL"), "Bearer credential (empty for observe mode)")
	)
	flag.Parse()
	log.SetPrefix("[shop] ")

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	var opts []sdk.Option
	if *credential != "" {
		opts = append(opts, sdk.WithCredential(*credential))
	}
	client, err := sdk.NewClient(*baseURL, opts...)
	if err != nil {
		log.Fatalf("configuration error: %v", err)
	}

	s := &shop{client: client, serviceID: *serviceID}

	mux := http.NewServeMux()
	mux.HandleFunc("/orders", s.handleOrder)
	mux.HandleFunc("/health", s.handleHealth)
	srv := &http.Server{Addr: *listen, Handler: mux}
	go func() {
		if err := srv.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
			log.Fatalf("client server failed: %v", err)
		}
	}()
	log.Printf("client endpoint listening on %s (POST /orders)", *listen)

	// Shop registers itself like any other participant — but without a push
	// Address: it does not accept mesh calls, it only initiates them. The
	// client talks to Shop over plain HTTP; no BFF or gateway layer exists.
	inst, err := meshsvc.Start(ctx, meshsvc.ServiceConfig{
		BaseURL:    *baseURL,
		ServiceID:  *serviceID,
		InstanceID: *instanceID,
		Name:       "shop",
		Version:    "1.0.0",
		Credential: *credential,
	})
	if err != nil {
		log.Fatalf("registration failed: %v", err)
	}
	log.Printf("registered as %s/%s (generation %d, no push address — initiates calls only)", inst.ServiceID, inst.InstanceID, inst.Generation)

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
		log.Printf("client server shutdown: %v", err)
	}
}
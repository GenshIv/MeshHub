// Command payments is a demo microservice for the MeshHub visualization demo.
//
// It performs a demonstration payment check: it validates the amount and
// issues a deterministic capture receipt. No real money, no external PSP —
// like every demo service it is an ordinary standalone HTTP application
// that registers with MeshHub and answers through the SDK push handler.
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

// ChargeRequest is the payload Shop sends with method "charge".
type ChargeRequest struct {
	OrderID     string `json:"order_id"`
	AmountCents int64  `json:"amount_cents"`
	Currency    string `json:"currency"`
}

// PaymentReceipt is the payload Payments answers with.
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

func main() {
	var (
		baseURL    = flag.String("base-url", envOr("MESHUB_BASE_URL", "http://127.0.0.1:8080"), "MeshHub base URL")
		serviceID  = flag.String("service-id", envOr("MESHUB_SERVICE_ID", "payments"), "Service ID to register as")
		instanceID = flag.String("instance-id", envOr("MESHUB_INSTANCE_ID", *serviceID+"-1"), "Instance ID to register as")
		address    = flag.String("address", envOr("MESHUB_ADDRESS_ADVERTISE", "http://127.0.0.1:9103"), "Address MeshHub pushes requests to")
		credential = flag.String("credential", os.Getenv("MESHUB_CREDENTIAL"), "Bearer credential (empty for observe mode)")
	)
	flag.Parse()
	log.SetPrefix("[payments] ")

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	u, err := url.Parse(*address)
	if err != nil || u.Port() == "" {
		log.Fatalf("configuration error: -address must be a URL with a port (e.g. http://127.0.0.1:9103): %v", err)
	}

	mux := http.NewServeMux()
	mux.Handle(sdk.PushPath, sdk.PushHandler(*serviceID, chargeHandler()))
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
		Name:       "payments",
		Version:    "1.0.0",
		Address:    *address,
		Methods:    []string{"charge"},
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

func chargeHandler() sdk.RequestHandler {
	return func(ctx context.Context, req *sdk.IncomingRequest) (sdk.RawMessage, error) {
		if req.Method != "charge" {
			return nil, fmt.Errorf("payments: unknown method %q", req.Method)
		}
		in, err := meshsvc.ParsePayload[ChargeRequest](req.Payload)
		if err != nil {
			return nil, fmt.Errorf("parse payload: %w", err)
		}
		// Demonstration check: a non-positive amount is a business rejection.
		// Returning an error here would fail the whole exchange as a delivery
		// failure — the demo keeps business rejections in the payload instead.
		if in.AmountCents <= 0 {
			return nil, fmt.Errorf("payments: amount must be positive, got %d", in.AmountCents)
		}
		receipt := PaymentReceipt{
			TransactionID: fmt.Sprintf("txn-%s-%x", in.OrderID, in.AmountCents&0xffffff),
			Status:        "captured",
			AmountCents:   in.AmountCents,
			Currency:      in.Currency,
			OrderID:       in.OrderID,
		}
		log.Printf("captured %d %s for %s (txn %s, trace %s)", receipt.AmountCents, receipt.Currency, in.OrderID, receipt.TransactionID, req.TraceID)
		return meshsvc.MarshalPayload(receipt)
	}
}
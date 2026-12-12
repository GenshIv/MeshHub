// Package meshsvc is small demo-only glue shared by the MeshHub demo
// microservices. It contains exactly two things:
//
//  1. the registered-instance lifecycle (register → heartbeat → deregister),
//     which every MeshHub participant must drive explicitly because the SDK
//     has no background automation;
//  2. SilentJSON payload helpers (the repository enforces SilentJSON as the
//     sole JSON implementation — encoding/json is rejected by
//     tools/check_json_imports).
//
// It is deliberately not a framework: every demo service stays an ordinary
// package main with its own HTTP handlers and its own application types.
package meshsvc

import (
	"context"
	"crypto/rand"
	"fmt"
	"reflect"
	"sync"
	"time"
	"unsafe"

	sj "github.com/GenshIv/silentjson/v2"
	sdk "meshhub/sdk/go"
)

// ServiceConfig describes one demo service instance at registration time.
type ServiceConfig struct {
	BaseURL    string // MeshHub base URL, e.g. http://127.0.0.1:8080
	ServiceID  string
	InstanceID string
	Name       string
	Version    string
	// Address is the URL MeshHub pushes requests to. Empty means the service
	// does not accept mesh calls (it only initiates them), e.g. Shop.
	Address    string
	Methods    []string
	Credential string        // Bearer credential; empty for observe mode
	HeartbeatEvery time.Duration // heartbeat cadence; default 10s
}

// Instance is a running registered instance: it owns the SDK client, the
// server-assigned generation, and the background heartbeat loop.
type Instance struct {
	Client     *sdk.Client
	ServiceID  string
	InstanceID string
	Generation int64

	hbCancel context.CancelFunc
	hbDone   chan struct{}
}

// Start registers the instance with MeshHub, sends the first heartbeat
// (registration alone leaves an instance "registered", not "healthy", and
// only healthy instances are routed to), and keeps it healthy with a
// background heartbeat until Shutdown is called.
func Start(ctx context.Context, cfg ServiceConfig) (*Instance, error) {
	var opts []sdk.Option
	if cfg.Credential != "" {
		opts = append(opts, sdk.WithCredential(cfg.Credential))
	}
	client, err := sdk.NewClient(cfg.BaseURL, opts...)
	if err != nil {
		return nil, fmt.Errorf("meshsvc: client: %w", err)
	}

	reg, err := client.Register(ctx, sdk.RegisterRequest{
		ServiceID:  cfg.ServiceID,
		InstanceID: cfg.InstanceID,
		Name:       cfg.Name,
		Version:    cfg.Version,
		Address:    cfg.Address,
		Methods:    cfg.Methods,
	})
	if err != nil {
		return nil, fmt.Errorf("meshsvc: register: %w", err)
	}
	if _, err := client.Heartbeat(ctx, cfg.ServiceID, cfg.InstanceID, reg.Generation); err != nil {
		return nil, fmt.Errorf("meshsvc: initial heartbeat: %w", err)
	}

	inst := &Instance{
		Client:     client,
		ServiceID:  cfg.ServiceID,
		InstanceID: cfg.InstanceID,
		Generation: reg.Generation,
	}
	every := cfg.HeartbeatEvery
	if every <= 0 {
		every = 10 * time.Second
	}
	hbCtx, cancel := context.WithCancel(context.Background())
	inst.hbCancel = cancel
	inst.hbDone = make(chan struct{})
	go inst.heartbeatLoop(hbCtx, every)
	return inst, nil
}

func (in *Instance) heartbeatLoop(ctx context.Context, every time.Duration) {
	defer close(in.hbDone)
	ticker := time.NewTicker(every)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			if _, err := in.Client.Heartbeat(ctx, in.ServiceID, in.InstanceID, in.Generation); err != nil && ctx.Err() == nil {
				// Heartbeat failures are reported, not fatal: MeshHub marks the
				// instance unhealthy after 30s without heartbeats and the next
				// tick retries.
				fmt.Printf("[%s] heartbeat: %v\n", in.ServiceID, err)
			}
		}
	}
}

// Shutdown stops the heartbeat loop and deregisters the instance, so MeshHub
// stops routing to it. Call it before stopping the service's HTTP server —
// this is the real, architecture-provided way to take a service out.
func (in *Instance) Shutdown(ctx context.Context) error {
	in.hbCancel()
	<-in.hbDone
	if _, err := in.Client.Deregister(ctx, in.ServiceID, in.InstanceID, in.Generation); err != nil {
		return fmt.Errorf("meshsvc: deregister: %w", err)
	}
	return nil
}

// NewID returns a random prefixed identifier, e.g. "req-3f2a9c…".
func NewID(prefix string) string {
	var b [8]byte
	if _, err := rand.Read(b[:]); err != nil {
		panic(err)
	}
	return fmt.Sprintf("%s-%x", prefix, b)
}

// --- synchronous request/response helper ------------------------------------------

// SendCall performs one real request/response exchange through MeshHub: it
// builds the envelope, sends it with SendRequest (the call blocks while the
// hub pushes the request to the destination and the destination answers
// inside that same push), parses the typed response, and measures the wall
// time of the full round trip (caller → hub → destination → hub → caller) in
// microseconds — MeshHub's own records keep whole milliseconds, and local
// demo exchanges are faster than that, so the caller-side measurement is the
// only place sub-millisecond precision exists.
//
// traceID is propagated into the envelope so that every exchange of one
// business operation lands in a single trace — this is how a call chain
// (A → B → C) is reconstructed downstream from MeshHub's own records alone.
// parentID links the envelope to the incoming message it was produced from.
// Both fields are informational for MeshHub's synchronous at-most-once
// delivery: they add no queueing, retry, or correlation machinery.
//
// Errors are returned as-is: *sdk.APIError carries the HTTP status and error
// code MeshHub reported; context.DeadlineExceeded means the destination did
// not answer within the caller's deadline. The caller decides the timeout —
// SendCall imposes none of its own.
func SendCall[Req, Resp any](ctx context.Context, client *sdk.Client, serviceID, traceID, parentID, destination, method string, req Req) (Resp, int64, error) {
	var out Resp
	raw, err := MarshalPayload(req)
	if err != nil {
		return out, 0, fmt.Errorf("meshsvc: marshal payload: %w", err)
	}
	env := &sdk.MessageEnvelope{
		MessageID:   NewID("req"),
		TraceID:     traceID,
		ParentID:    parentID,
		Source:      serviceID,
		Destination: destination,
		Method:      method,
		Type:        sdk.TypeRequest,
		Timestamp:   time.Now().Unix(),
		Payload:     raw,
	}
	start := time.Now()
	resp, err := client.SendRequest(ctx, env)
	durUs := time.Since(start).Microseconds()
	if err != nil {
		return out, durUs, err
	}
	parsed, perr := ParsePayload[Resp](resp.Payload)
	if perr != nil {
		return out, durUs, fmt.Errorf("meshsvc: parse response: %w", err)
	}
	return parsed, durUs, nil
}

// --- SilentJSON payload helpers ------------------------------------------------

var registryCache sync.Map // reflect.Type -> *sj.Registry

func registryFor(t reflect.Type) *sj.Registry {
	if cached, ok := registryCache.Load(t); ok {
		return cached.(*sj.Registry)
	}
	reg := sj.BuildRegistry(t)
	registryCache.Store(t, reg)
	return reg
}

// MarshalPayload serializes a typed payload with SilentJSON.
func MarshalPayload[T any](v T) (sdk.RawMessage, error) {
	t := reflect.TypeOf(v)
	if t == nil {
		return nil, fmt.Errorf("meshsvc: nil payload type")
	}
	reg := registryFor(t)
	if reg.Err() != nil {
		return nil, fmt.Errorf("meshsvc: registry: %w", reg.Err())
	}
	buf := make([]byte, 0, 512)
	return sdk.RawMessage(sj.Marshal(&v, reg, buf)), nil
}

// ParsePayload deserializes a SilentJSON payload into a typed value.
func ParsePayload[T any](data []byte) (T, error) {
	var out T
	t := reflect.TypeOf(out)
	if t == nil {
		return out, fmt.Errorf("meshsvc: nil payload type")
	}
	reg := registryFor(t)
	if reg.Err() != nil {
		return out, fmt.Errorf("meshsvc: registry: %w", reg.Err())
	}
	if err := sj.ParseObject(data, reg, unsafe.Pointer(&out)); err != nil {
		return out, fmt.Errorf("meshsvc: parse: %w", err)
	}
	return out, nil
}

// MarshalJSON serializes any SilentJSON-supported value into a fresh byte
// slice. Use it for HTTP responses of the demo services themselves.
func MarshalJSON[T any](v T) ([]byte, error) {
	raw, err := MarshalPayload(v)
	if err != nil {
		return nil, err
	}
	return []byte(raw), nil
}
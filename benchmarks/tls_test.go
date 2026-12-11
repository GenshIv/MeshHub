package benchmarks

import (
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"fmt"
	"math/big"
	"net"
	"net/http"
	"testing"
	"time"

	"meshhub/internal/core"

	sdk "meshhub/sdk/go"
)

// TestTransport_TLSOverhead measures what TLS adds to the request path on
// loopback. The canonical benchmarks run plaintext on 127.0.0.1; this
// scenario re-runs the same closed loop with every leg encrypted:
//
//	caller → hub      (SDK client, TLS trust override)
//	hub → destination (push client injected via core.WithPushHTTPClient,
//	                   TLS trust override)
//
// The responder's answer rides back on the push connection, so the exchange
// covers both TLS sessions' record protection end to end. Certificates are
// self-signed ECDSA P-256 for 127.0.0.1/localhost and every client trusts
// them unconditionally (InsecureSkipVerify): the measurement covers crypto
// cost — handshake amortization plus AES-GCM record protection — not
// certificate plumbing. Production terminates TLS at a proxy (docs/09), so
// these numbers bound the cost of encrypting the internal legs.
//
// Points: W=1 (pure per-exchange latency) and W=32 (throughput), 3 s each,
// plaintext arm and TLS arm at every point, same responder shape (SDK
// PushHandler echo), same payload, same transport pool sizes on both arms.
func TestTransport_TLSOverhead(t *testing.T) {
	requireBenchEnv(t)

	cert := selfSignedLoopbackCert(t)
	srvTLS := &tls.Config{Certificates: []tls.Certificate{cert}}
	clientTLS := &tls.Config{InsecureSkipVerify: true}

	// Push client mirroring the messaging-layer default (5 s dial bound,
	// 30 s keepalive, 1024/128 idle pools, 90 s idle timeout) with TLS trust
	// for the self-signed responder certificate.
	pushTLSClient := &http.Client{Transport: &http.Transport{
		DialContext:         (&net.Dialer{Timeout: 5 * time.Second, KeepAlive: 30 * time.Second}).DialContext,
		MaxIdleConns:        1024,
		MaxIdleConnsPerHost: 128,
		IdleConnTimeout:     90 * time.Second,
		TLSClientConfig:     clientTLS,
	}}

	// Plaintext stack.
	plainH := startHarness(t, harnessOpts{})
	plainC := newClient(t, plainH.url)
	startResponder(t, plainC, responderOpts{ServiceID: "svc-tls-plain", InstanceID: "inst-plain"})

	// TLS stack: hub served over TLS, responder pushed over TLS.
	tlsH := startHarness(t, harnessOpts{
		TLS: srvTLS,
		CoreOpts: []core.CoreOption{
			core.WithPushHTTPClient(pushTLSClient),
		},
	})
	tlsC := newClientTransport(t, tlsH.url, clientTLS)
	startResponder(t, tlsC, responderOpts{
		ServiceID:  "svc-tls",
		InstanceID: "inst-tls",
		TLS:        srvTLS,
	})

	const pointDuration = 3 * time.Second

	// Warmup: one request per stack so handshakes and connection setup stay
	// out of the measured windows (keep-alive pools carry the load).
	for _, pair := range []struct {
		c *sdk.Client
		s string
	}{
		{plainC, "svc-tls-plain"},
		{tlsC, "svc-tls"},
	} {
		runClosedLoop(t, pair.c, loopOpts{
			SourceService:      "svc-tls-caller",
			DestinationService: pair.s,
			Method:             "echo",
			Workers:            1,
			RunsPerWorker:      1,
		})
	}

	// Discarded W=32 warmup windows: the first high-allocation window of a
	// process pays one-time heap-growth and page-fault costs (measured on
	// this machine as a ~2× throughput dip for whichever W=32 window runs
	// first, plain or TLS alike; alternating-window experiments show both
	// stacks converge once the heap is grown). Without this, the first
	// measured arm would be charged the growth cost and the comparison
	// would measure the allocator, not TLS.
	for _, pair := range []struct {
		c *sdk.Client
		s string
	}{
		{plainC, "svc-tls-plain"},
		{tlsC, "svc-tls"},
	} {
		runClosedLoop(t, pair.c, loopOpts{
			SourceService:      "svc-tls-caller",
			DestinationService: pair.s,
			Method:             "echo",
			Workers:            32,
			Duration:           2 * time.Second,
		})
	}

	for _, w := range []int{1, 32} {
		// ---- plaintext arm --------------------------------------------------
		plainLabel := fmt.Sprintf("tls_overhead_w%d_plain", w)
		plainCPU0 := cpuSeconds()
		plainMem0 := readMem()
		plainStart := time.Now()
		plainOut := runClosedLoop(t, plainC, loopOpts{
			SourceService:      "svc-tls-caller",
			DestinationService: "svc-tls-plain",
			Method:             "echo",
			Workers:            w,
			Duration:           pointDuration,
		})
		plainElapsed := time.Since(plainStart)
		plainCPU1 := cpuSeconds()
		plainMem1 := readMem()
		pm := mergeOutcomes(plainOut)
		assertCleanRun(t, plainLabel, pm)
		logMerged(t, plainLabel, pm, plainElapsed)
		logMemDelta(t, plainLabel, plainCPU0, plainCPU1, plainMem0, plainMem1, plainElapsed)

		// ---- TLS arm ----------------------------------------------------------
		tlsLabel := fmt.Sprintf("tls_overhead_w%d_tls", w)
		tlsCPU0 := cpuSeconds()
		tlsMem0 := readMem()
		tlsStart := time.Now()
		tlsOut := runClosedLoop(t, tlsC, loopOpts{
			SourceService:      "svc-tls-caller",
			DestinationService: "svc-tls",
			Method:             "echo",
			Workers:            w,
			Duration:           pointDuration,
		})
		tlsElapsed := time.Since(tlsStart)
		tlsCPU1 := cpuSeconds()
		tlsMem1 := readMem()
		tlm := mergeOutcomes(tlsOut)
		assertCleanRun(t, tlsLabel, tlm)
		logMerged(t, tlsLabel, tlm, tlsElapsed)
		logMemDelta(t, tlsLabel, tlsCPU0, tlsCPU1, tlsMem0, tlsMem1, tlsElapsed)

		// ---- overhead ---------------------------------------------------------
		plainSecs := plainElapsed.Seconds()
		tlsSecs := tlsElapsed.Seconds()
		plainMsgS := float64(pm.ok) / plainSecs
		tlsMsgS := float64(tlm.ok) / tlsSecs
		plainCPUUs := (plainCPU1 - plainCPU0) * 1e6 / float64(pm.completed)
		tlsCPUUs := (tlsCPU1 - tlsCPU0) * 1e6 / float64(tlm.completed)
		plainAlloc := float64(plainMem1.allocBytes-plainMem0.allocBytes) / float64(pm.completed)
		tlsAlloc := float64(tlsMem1.allocBytes-tlsMem0.allocBytes) / float64(tlm.completed)

		p50p := percentile(pm.latencies, 0.50)
		p50t := percentile(tlm.latencies, 0.50)
		p99p := percentile(pm.latencies, 0.99)
		p99t := percentile(tlm.latencies, 0.99)

		t.Logf("BENCH|tls_overhead|w=%d|delta|lat_p50_plain=%s|lat_p50_tls=%s|lat_p50_overhead_pct=%.1f|lat_p99_plain=%s|lat_p99_tls=%s|lat_p99_overhead_pct=%.1f|msg_s_plain=%.0f|msg_s_tls=%.0f|msg_s_delta_pct=%.1f|cpu_us_per_msg_plain=%.1f|cpu_us_per_msg_tls=%.1f|cpu_overhead_pct=%.1f|alloc_bytes_per_msg_plain=%.0f|alloc_bytes_per_msg_tls=%.0f",
			w,
			p50p, p50t, pctDiff(p50t, p50p),
			p99p, p99t, pctDiff(p99t, p99p),
			plainMsgS, tlsMsgS, pctDiff(tlsMsgS, plainMsgS),
			plainCPUUs, tlsCPUUs, pctDiff(tlsCPUUs, plainCPUUs),
			plainAlloc, tlsAlloc)
		t.Logf("TLS overhead at w=%d: p50 %s → %s (%+.1f%%), p99 %s → %s (%+.1f%%), throughput %+.1f%%, CPU %+.1f%%",
			w, p50p, p50t, pctDiff(p50t, p50p), p99p, p99t, pctDiff(p99t, p99p),
			pctDiff(tlsMsgS, plainMsgS), pctDiff(tlsCPUUs, plainCPUUs))
	}
}

// pctDiff returns the percentage change of v relative to base. It accepts
// both float64 ratios and time.Duration percentiles.
func pctDiff[T float64 | time.Duration](v, base T) float64 {
	b := float64(base)
	if b == 0 {
		return 0
	}
	return (float64(v) - b) / b * 100
}

// selfSignedLoopbackCert mints a self-signed ECDSA P-256 certificate valid
// for 127.0.0.1 and localhost. It is a scenario fixture: every benchmark
// client trusts it unconditionally, so no trust configuration is measured.
func selfSignedLoopbackCert(t *testing.T) tls.Certificate {
	t.Helper()
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatalf("generate key: %v", err)
	}
	tmpl := x509.Certificate{
		SerialNumber:          big.NewInt(1),
		Subject:               pkix.Name{CommonName: "meshhub-bench"},
		NotBefore:             time.Now().Add(-time.Hour),
		NotAfter:              time.Now().Add(24 * time.Hour),
		KeyUsage:              x509.KeyUsageDigitalSignature | x509.KeyUsageCertSign,
		ExtKeyUsage:           []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth},
		BasicConstraintsValid: true,
		IsCA:                  true,
		IPAddresses:           []net.IP{net.ParseIP("127.0.0.1")},
		DNSNames:              []string{"localhost"},
	}
	der, err := x509.CreateCertificate(rand.Reader, &tmpl, &tmpl, &key.PublicKey, key)
	if err != nil {
		t.Fatalf("create certificate: %v", err)
	}
	return tls.Certificate{Certificate: [][]byte{der}, PrivateKey: key}
}

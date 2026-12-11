// Command pandabench measures the throughput and end-to-end latency of Kafka
// (here: Redpanda's Pandaproxy REST interface) over plain HTTP/1.1 — the same
// wire protocol MeshHub speaks — so a MeshHub-vs-Kafka comparison can separate
// the cost of HTTP from the cost of the broker itself. The native-protocol
// numbers (kafkabench) show the broker's ceiling; this shows what the same
// broker delivers when every client call is an HTTP request.
//
// It is a comparison harness, deliberately kept in its own Go module
// (benchmarks/kafka-comparison) so no dependency ever enters MeshHub's go.mod.
//
// The workload is NOT identical to MeshHub's saturation test: Pandaproxy can
// batch many records into one POST and consumers pull via long-poll, while
// MeshHub is request/response with per-message queues. The batch=1 produce
// level is the closest analog to MeshHub's per-message HTTP cost.
package main

import (
	"bytes"
	"context"
	"flag"
	"fmt"
	"io"
	"log"
	"net/http"
	"reflect"
	"sort"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"
	"unsafe"

	sj "github.com/GenshIv/silentjson/v2"
)

var (
	base       = flag.String("base", "http://localhost:8082", "Pandaproxy base URL")
	topicProd  = flag.String("topic-prod", "meshhub-http-prod", "topic for the produce-throughput sweep")
	topicCons  = flag.String("topic-cons", "meshhub-http-cons", "topic for the consume-throughput test")
	topicLat   = flag.String("topic-lat", "meshhub-http-lat", "topic for the closed-loop latency test")
	payloadSz  = flag.Int("payload", 256, "record value payload size in bytes")
	batchSz    = flag.Int("batch", 100, "records per HTTP POST (consume/latency produce path)")
	duration   = flag.Duration("duration", 5*time.Second, "produce-throughput run duration per level")
	nCons      = flag.Int("consumers", 4, "consumer instances in the consume test")
	consTotal  = flag.Int64("cons-total", 1_000_000, "messages to produce+consume in the consume test")
	latSamples = flag.Int("lat-samples", 1000, "closed-loop produce->consume latency samples")
	latPollMS  = flag.Int("lat-poll-ms", 50, "long-poll timeout (ms) for the latency consumer")
	batches    = flag.String("batches", "1", "comma-separated records-per-POST levels for the produce sweep (MeshHub-comparable: 1)")
	levels     = flag.String("levels", "1,4,8,16,32,64,128,256", "comma-separated producer-count levels for the produce sweep")
	only       = flag.String("only", "produce,consume,latency", "comma-separated subset to run")
)

// parseIntList parses a comma-separated list of positive integers.
func parseIntList(s string) []int {
	var out []int
	for _, part := range strings.Split(s, ",") {
		part = strings.TrimSpace(part)
		if part == "" {
			continue
		}
		n, err := strconv.Atoi(part)
		if err != nil || n <= 0 {
			log.Fatalf("bad integer %q in %q", part, s)
		}
		out = append(out, n)
	}
	if len(out) == 0 {
		log.Fatalf("empty integer list %q", s)
	}
	return out
}

// ppRecord is one element of a Pandaproxy records response
// (application/vnd.kafka.json.v2+json). The "key" field is ignored.
type ppRecord struct {
	Topic     string        `json:"topic"`
	Value     sj.RawMessage `json:"value"`
	Partition int           `json:"partition"`
	Offset    int64         `json:"offset"`
}

// ppConsumerInfo is the response of POST /consumers/{group}.
type ppConsumerInfo struct {
	InstanceID string `json:"instance_id"`
	BaseURI    string `json:"base_uri"`
}

// latValue is the record value used by the closed-loop latency test.
type latValue struct {
	Ts int64  `json:"ts"`
	D  string `json:"d"`
}

var (
	recordReg = mustRegistry(reflect.TypeOf(ppRecord{}))
	consReg   = mustRegistry(reflect.TypeOf(ppConsumerInfo{}))
	latReg    = mustRegistry(reflect.TypeOf(latValue{}))
)

func mustRegistry(t reflect.Type) *sj.Registry {
	reg := sj.BuildRegistry(t)
	if reg.Err() != nil {
		log.Fatalf("registry for %s: %v", t, reg.Err())
	}
	return reg
}

func enabled(name string) bool {
	for _, s := range strings.Split(*only, ",") {
		if strings.TrimSpace(s) == name {
			return true
		}
	}
	return false
}

// digits returns n bytes of fixed digit data (same payload as kafkabench).
func digits(n int) []byte {
	b := make([]byte, n)
	for i := range b {
		b[i] = byte('0' + i%10)
	}
	return b
}

// newClient builds a pooled HTTP client. With MaxIdleConnsPerHost high, every
// producer/consumer goroutine keeps its own persistent connection — the
// realistic best case for HTTP/1.1 keep-alive.
func newClient() *http.Client {
	return &http.Client{Transport: &http.Transport{
		MaxIdleConns:        1024,
		MaxIdleConnsPerHost: 1024,
		IdleConnTimeout:     2 * time.Minute,
	}}
}

// buildProduceBody constructs the POST /topics/{topic} body:
// {"records":[{"value":{"d":"<payload>"}}, ... x batch]}.
func buildProduceBody(payload []byte, batch int) []byte {
	rec := make([]byte, 0, len(payload)+24)
	rec = append(rec, `{"value":{"d":"`...)
	rec = append(rec, payload...)
	rec = append(rec, `"}}`...)
	var b bytes.Buffer
	b.Grow((len(rec) + 1) * batch)
	b.WriteString(`{"records":[`)
	for i := 0; i < batch; i++ {
		if i > 0 {
			b.WriteByte(',')
		}
		b.Write(rec)
	}
	b.WriteString(`]}`)
	return b.Bytes()
}

// postRecords sends one produce request and drains the response so the
// connection can be reused. Returns the HTTP status code.
func postRecords(ctx context.Context, c *http.Client, url string, body []byte) (int, error) {
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, url, bytes.NewReader(body))
	if err != nil {
		return 0, err
	}
	req.Header.Set("Content-Type", "application/vnd.kafka.json.v2+json")
	resp, err := c.Do(req)
	if err != nil {
		return 0, err
	}
	io.Copy(io.Discard, resp.Body)
	resp.Body.Close()
	return resp.StatusCode, nil
}

// jsonPost sends a JSON body with the given content type and returns the
// status code and (small) response body.
func jsonPost(ctx context.Context, c *http.Client, url, contentType string, body []byte) (int, []byte, error) {
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, url, bytes.NewReader(body))
	if err != nil {
		return 0, nil, err
	}
	req.Header.Set("Content-Type", contentType)
	resp, err := c.Do(req)
	if err != nil {
		return 0, nil, err
	}
	defer resp.Body.Close()
	respBody, err := io.ReadAll(io.LimitReader(resp.Body, 1<<20))
	if err != nil {
		return resp.StatusCode, nil, err
	}
	return resp.StatusCode, respBody, nil
}

// produceThroughput runs nProducers open-loop HTTP producers for dur, each
// POSTing prebuilt batches as fast as the proxy accepts them. Returns the
// total acked record count, per-POST latencies, and elapsed wall time.
func produceThroughput(ctx context.Context, c *http.Client, nProducers int, body []byte, batch int, dur time.Duration) (int64, []float64, time.Duration) {
	url := *base + "/topics/" + *topicProd
	var total int64
	lats := make([][]float64, nProducers)
	var wg sync.WaitGroup
	pctx, cancel := context.WithCancel(ctx)
	for p := 0; p < nProducers; p++ {
		wg.Add(1)
		go func(p int) {
			defer wg.Done()
			local := int64(0)
			mylats := make([]float64, 0, 1024)
			for pctx.Err() == nil {
				start := time.Now()
				code, err := postRecords(pctx, c, url, body)
				elMS := float64(time.Since(start).Microseconds()) / 1000.0
				if err != nil {
					if pctx.Err() == nil {
						log.Printf("producer error: %v", err)
					}
					break
				}
				if code != 200 {
					log.Printf("producer: HTTP %d", code)
					break
				}
				local += int64(batch)
				mylats = append(mylats, elMS)
			}
			atomic.AddInt64(&total, local)
			lats[p] = mylats
		}(p)
	}
	start := time.Now()
	timer := time.AfterFunc(dur, cancel)
	wg.Wait()
	timer.Stop()
	var all []float64
	for _, l := range lats {
		all = append(all, l...)
	}
	sort.Float64s(all)
	return atomic.LoadInt64(&total), all, time.Since(start)
}

// produceFixedHTTP produces exactly total records across nProducers over HTTP.
func produceFixedHTTP(ctx context.Context, c *http.Client, total int64, payload []byte, nProducers int) (int64, time.Duration) {
	fullBody := buildProduceBody(payload, *batchSz)
	url := *base + "/topics/" + *topicCons
	var made int64
	var wg sync.WaitGroup
	per := total / int64(nProducers)
	start := time.Now()
	for p := 0; p < nProducers; p++ {
		mine := per
		if p == nProducers-1 {
			mine = total - per*int64(nProducers-1)
		}
		wg.Add(1)
		go func(mine int64) {
			defer wg.Done()
			for mine > 0 {
				n := int64(*batchSz)
				body := fullBody
				if mine < n {
					n = mine
					body = buildProduceBody(payload, int(n))
				}
				code, err := postRecords(ctx, c, url, body)
				if err != nil {
					log.Printf("produceFixedHTTP error: %v", err)
					return
				}
				if code != 200 {
					log.Printf("produceFixedHTTP: HTTP %d", code)
					return
				}
				atomic.AddInt64(&made, n)
				mine -= n
			}
		}(mine)
	}
	wg.Wait()
	return atomic.LoadInt64(&made), time.Since(start)
}

// createConsumer creates (or joins) a consumer-group instance and subscribes
// it to topic. Returns the instance base_uri (rewritten to localhost, since
// Pandaproxy advertises 0.0.0.0).
func createConsumer(ctx context.Context, c *http.Client, group, instance, topic string) (string, error) {
	createBody := []byte(`{"name":"` + instance + `","format":"json","auto.offset.reset":"earliest"}`)
	code, body, err := jsonPost(ctx, c, *base+"/consumers/"+group, "application/vnd.kafka.v2+json", createBody)
	if err != nil {
		return "", err
	}
	if code != 200 {
		return "", fmt.Errorf("consumer create: HTTP %d: %s", code, body)
	}
	var info ppConsumerInfo
	if err := sj.ParseObject(body, consReg, unsafe.Pointer(&info)); err != nil {
		return "", err
	}
	baseURI := strings.Replace(info.BaseURI, "0.0.0.0", "localhost", 1)
	subBody := []byte(`{"topics":["` + topic + `"]}`)
	code, body, err = jsonPost(ctx, c, baseURI+"/subscription", "application/vnd.kafka.v2+json", subBody)
	if err != nil {
		return "", err
	}
	if code != 200 && code != 204 {
		return "", fmt.Errorf("subscribe: HTTP %d: %s", code, body)
	}
	return baseURI, nil
}

// pollRecords performs one long-poll of a consumer instance's records.
// scratch is a reusable destination buffer: sj.UnmarshalSlice parses in place
// and requires pre-allocated capacity, so it is grown on demand and reused
// across polls. The returned slice aliases scratch and is only valid until
// the next poll that uses the same buffer.
func pollRecords(ctx context.Context, c *http.Client, baseURL string, timeoutMS int, scratch *[]ppRecord) ([]ppRecord, error) {
	url := fmt.Sprintf("%s/records?timeout=%d&max_bytes=8388608", baseURL, timeoutMS)
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, url, nil)
	if err != nil {
		return nil, err
	}
	req.Header.Set("Accept", "application/vnd.kafka.json.v2+json")
	resp, err := c.Do(req)
	if err != nil {
		return nil, err
	}
	defer resp.Body.Close()
	body, err := io.ReadAll(io.LimitReader(resp.Body, 64<<20))
	if err != nil {
		return nil, err
	}
	if resp.StatusCode == 204 {
		return nil, nil
	}
	if resp.StatusCode != 200 {
		return nil, fmt.Errorf("poll: HTTP %d: %s", resp.StatusCode, body)
	}
	if len(bytes.TrimSpace(body)) == 0 {
		return nil, nil
	}
	for {
		// Every record occupies at least ~48 bytes on the wire, so
		// len(body)/48+16 bounds the element count; the retry below covers
		// any estimate miss.
		need := len(body)/48 + 16
		if need > len(*scratch) {
			*scratch = make([]ppRecord, need)
		}
		recs, err := sj.UnmarshalSlice[ppRecord](body, recordReg, *scratch)
		if err != nil {
			if strings.Contains(err.Error(), "insufficient capacity") && len(*scratch) < 1<<22 {
				*scratch = make([]ppRecord, 2*len(*scratch)+16)
				continue
			}
			return nil, err
		}
		return recs, nil
	}
}

// consumeThroughput produces total records over HTTP, then reads them back
// with n consumer instances in one group. Returns produced and consumed
// counts plus the produce/consume elapsed times.
func consumeThroughput(ctx context.Context, c *http.Client, total int64, payload []byte) (int64, int64, time.Duration, time.Duration, error) {
	group := fmt.Sprintf("httpcons-%d", time.Now().UnixNano())
	bases := make([]string, *nCons)
	for i := 0; i < *nCons; i++ {
		b, err := createConsumer(ctx, c, group, fmt.Sprintf("inst-%d", i), *topicCons)
		if err != nil {
			return 0, 0, 0, 0, err
		}
		bases[i] = b
	}
	time.Sleep(500 * time.Millisecond) // let the group settle

	produced, pel := produceFixedHTTP(ctx, c, total, payload, 8)

	var consumed int64
	cctx, ccancel := context.WithCancel(ctx)
	var wg sync.WaitGroup
	for i := 0; i < *nCons; i++ {
		wg.Add(1)
		go func(baseURL string) {
			defer wg.Done()
			var scratch []ppRecord
			for cctx.Err() == nil {
				recs, err := pollRecords(cctx, c, baseURL, 1000, &scratch)
				if err != nil {
					if cctx.Err() == nil {
						log.Printf("consumer error: %v", err)
					}
					return
				}
				if n := len(recs); n > 0 && atomic.AddInt64(&consumed, int64(n)) >= produced {
					ccancel()
					return
				}
			}
		}(bases[i])
	}
	start := time.Now()
	timer := time.AfterFunc(5*time.Minute, ccancel)
	wg.Wait()
	timer.Stop()
	return produced, atomic.LoadInt64(&consumed), pel, time.Since(start), nil
}

// latencyTest measures closed-loop produce->consume latency over HTTP: one
// record is in flight at a time; the producer POSTs it and waits until the
// polling consumer reports it back.
func latencyTest(ctx context.Context, c *http.Client, payload []byte, samples int) []float64 {
	group := fmt.Sprintf("httplat-%d", time.Now().UnixNano())
	baseURI, err := createConsumer(ctx, c, group, "inst-0", *topicLat)
	if err != nil {
		log.Printf("latency consumer error: %v", err)
		return nil
	}
	time.Sleep(500 * time.Millisecond) // let the group settle

	var mu sync.Mutex
	var lats []float64
	ack := make(chan struct{}, 1)
	lctx, lcancel := context.WithCancel(ctx)
	var wg sync.WaitGroup

	consumerDone := make(chan struct{})
	wg.Add(1)
	go func() {
		defer wg.Done()
		defer close(consumerDone)
		var scratch []ppRecord
		for lctx.Err() == nil {
			recs, err := pollRecords(lctx, c, baseURI, *latPollMS, &scratch)
			if err != nil {
				if lctx.Err() == nil {
					log.Printf("latency consumer: %v", err)
				}
				return
			}
			for _, rec := range recs {
				var v latValue
				if err := sj.ParseObject([]byte(rec.Value), latReg, unsafe.Pointer(&v)); err != nil {
					continue
				}
				latMS := float64(time.Since(time.Unix(0, v.Ts)).Microseconds()) / 1000.0
				mu.Lock()
				lats = append(lats, latMS)
				mu.Unlock()
				select {
				case ack <- struct{}{}:
				default:
				}
			}
		}
	}()

	url := *base + "/topics/" + *topicLat
sampleLoop:
	for i := 0; i < samples; i++ {
		if lctx.Err() != nil {
			break
		}
		val := make([]byte, 0, len(payload)+64)
		val = append(val, `{"records":[{"value":{"ts":`...)
		val = strconv.AppendUint(val, uint64(time.Now().UnixNano()), 10)
		val = append(val, `,"d":"`...)
		val = append(val, payload...)
		val = append(val, `"}}]}`...)
		code, err := postRecords(lctx, c, url, val)
		if err != nil {
			log.Printf("latency producer error: %v", err)
			break
		}
		if code != 200 {
			log.Printf("latency producer: HTTP %d", code)
			break
		}
		select {
		case <-ack:
		case <-consumerDone:
			log.Printf("latency: consumer stopped early after %d/%d samples", i, samples)
			lcancel()
			break sampleLoop
		case <-lctx.Done():
		}
	}
	time.Sleep(300 * time.Millisecond) // let the consumer drain the last record
	lcancel()
	wg.Wait()
	return lats
}

func pct(sorted []float64, p float64) float64 {
	if len(sorted) == 0 {
		return 0
	}
	idx := int(p * float64(len(sorted)))
	if idx >= len(sorted) {
		idx = len(sorted) - 1
	}
	return sorted[idx]
}

func main() {
	flag.Parse()
	payload := digits(*payloadSz)
	c := newClient()
	ctx := context.Background()
	fmt.Printf("pandabench: base=%s payload=%dB batch=%d duration=%s consumers=%d cons-total=%d lat-samples=%d\n",
		*base, *payloadSz, *batchSz, *duration, *nCons, *consTotal, *latSamples)

	if enabled("produce") {
		fmt.Println("\n=== HTTP produce throughput (POST /topics/{t}, json v2, keep-alive) ===")
		for _, batch := range parseIntList(*batches) {
			body := buildProduceBody(payload, batch)
			fmt.Printf("  -- batch=%d record(s)/POST --\n", batch)
			for _, n := range parseIntList(*levels) {
				total, lats, el := produceThroughput(ctx, c, n, body, batch, *duration)
				rps := float64(total) / el.Seconds()
				fmt.Printf("     producers=%-3d records=%-10d elapsed=%-7s => %10.0f rec/s (%9.0f req/s)  POST p50=%.2fms p95=%.2fms p99=%.2fms\n",
					n, total, el.Round(time.Millisecond), rps, rps/float64(batch), pct(lats, 0.50), pct(lats, 0.95), pct(lats, 0.99))
			}
		}
	}

	if enabled("consume") {
		fmt.Println("\n=== HTTP consume throughput (consumer group + long-poll) ===")
		produced, consumed, pel, cel, err := consumeThroughput(ctx, c, *consTotal, payload)
		if err != nil {
			log.Printf("consume test failed: %v", err)
		} else {
			fmt.Printf("  produced %d records over HTTP in %s (%.0f rec/s)\n",
				produced, pel.Round(time.Millisecond), float64(produced)/pel.Seconds())
			fmt.Printf("  consumed %d with %d consumer instances in %s => %.0f rec/s\n",
				consumed, *nCons, cel.Round(time.Millisecond), float64(consumed)/cel.Seconds())
		}
	}

	if enabled("latency") {
		fmt.Println("\n=== End-to-end latency (closed-loop HTTP produce->consume, 1 record in flight) ===")
		lats := latencyTest(ctx, c, payload, *latSamples)
		sort.Float64s(lats)
		if len(lats) == 0 {
			fmt.Println("  no samples collected")
		} else {
			var sum float64
			for _, l := range lats {
				sum += l
			}
			fmt.Printf("  samples=%d  mean=%.2fms  p50=%.2fms  p95=%.2fms  p99=%.2fms  max=%.2fms\n",
				len(lats), sum/float64(len(lats)), pct(lats, 0.50), pct(lats, 0.95), pct(lats, 0.99), lats[len(lats)-1])
		}
	}
}

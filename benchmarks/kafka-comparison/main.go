// Command kafkabench measures the throughput and end-to-end latency of a
// Kafka-protocol broker (here: Redpanda) so MeshHub's saturation numbers can be
// put in context. It is a comparison harness, deliberately kept in its own Go
// module (benchmarks/kafka-comparison) so the kafka-go dependency never enters
// MeshHub's go.mod.
//
// The workload is NOT identical to MeshHub's request/response saturation test:
// Kafka is a partitioned persistent log with batching; MeshHub is an in-memory
// broker with per-instance queues and long-poll. This measures the broker's raw
// message capacity and produce->consume latency for an approximate comparison.
package main

import (
	"context"
	"encoding/binary"
	"flag"
	"fmt"
	"log"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	kgo "github.com/segmentio/kafka-go"
)

var (
	brokers    = flag.String("brokers", "localhost:9092", "broker address (host:port)")
	topicProd  = flag.String("topic-prod", "meshhub-bench-prod", "topic for the producer-throughput sweep")
	topicCons  = flag.String("topic-cons", "meshhub-bench-cons", "topic for the consumer-throughput test")
	topicLat   = flag.String("topic-lat", "meshhub-bench-lat", "topic for the latency test")
	payloadSz  = flag.Int("payload", 256, "message payload size in bytes")
	duration   = flag.Duration("duration", 5*time.Second, "run duration per producer level")
	batchSz    = flag.Int("batch", 1000, "messages per synchronous producer batch")
	nCons      = flag.Int("consumers", 4, "consumer-group size for the consumer test")
	consTotal  = flag.Int64("cons-total", 2_000_000, "messages to produce+consume in the consumer test")
	latSamples = flag.Int("lat-samples", 3000, "closed-loop produce->consume latency samples")
	only       = flag.String("only", "producer,consumer,latency", "comma-separated subset to run")
)

func enabled(name string) bool {
	for _, s := range strings.Split(*only, ",") {
		if strings.TrimSpace(s) == name {
			return true
		}
	}
	return false
}

// makePayload returns n bytes of fixed, incompressible-ish data.
func makePayload(n int) []byte {
	b := make([]byte, n)
	for i := range b {
		b[i] = byte('0' + i%10)
	}
	return b
}

// newThroughputWriter builds a Writer tuned for capacity: synchronous batches,
// leader ack (RequireOne), no compression (MeshHub does not compress).
//
// BatchTimeout MUST be small: kafka-go's default is 1s, and a synchronous
// WriteMessages waits for each per-partition batch to either fill (BatchSize)
// or expire (BatchTimeout). With round-robin over 12 partitions a 1000-message
// call yields ~83 messages/partition — far below BatchSize — so without a small
// BatchTimeout every call would stall ~1s on the timer (the measured 800 msg/s
// artifact). 1ms flushes the partial batch promptly while still batching the
// whole call's messages per partition.
func newThroughputWriter(topic string) *kgo.Writer {
	return &kgo.Writer{
		Addr:         kgo.TCP(*brokers),
		Topic:        topic,
		RequiredAcks: kgo.RequireOne,
		BatchSize:    *batchSz * 2,
		BatchBytes:   32 << 20,
		BatchTimeout: time.Millisecond,
		MaxAttempts:  5,
		Async:        false,
	}
}

// producerThroughput runs nProducers open-loop producers for dur, each sending
// synchronous batches as fast as the broker allows. Returns total acked messages
// and elapsed wall time.
func producerThroughput(ctx context.Context, topic string, nProducers int, payload []byte, dur time.Duration) (int64, time.Duration) {
	var total int64
	var wg sync.WaitGroup
	pctx, pcancel := context.WithCancel(ctx)
	for p := 0; p < nProducers; p++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			w := newThroughputWriter(topic)
			defer w.Close()
			buf := make([]kgo.Message, 0, *batchSz)
			local := int64(0)
			for pctx.Err() == nil {
				buf = buf[:0]
				for i := 0; i < *batchSz; i++ {
					buf = append(buf, kgo.Message{Value: payload})
				}
				if err := w.WriteMessages(pctx, buf...); err != nil {
					if pctx.Err() == nil {
						log.Printf("producer error: %v", err)
					}
					break
				}
				local += int64(len(buf))
			}
			atomic.AddInt64(&total, local)
		}()
	}
	start := time.Now()
	timer := time.AfterFunc(dur, pcancel)
	wg.Wait()
	timer.Stop()
	return atomic.LoadInt64(&total), time.Since(start)
}

// produceFixed produces exactly total messages across nProducers and waits.
func produceFixed(ctx context.Context, topic string, total int64, payload []byte, nProducers int) (int64, time.Duration) {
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
			w := newThroughputWriter(topic)
			defer w.Close()
			buf := make([]kgo.Message, 0, *batchSz)
			for mine > 0 {
				n := int64(*batchSz)
				if n > mine {
					n = mine
				}
				buf = buf[:0]
				for i := int64(0); i < n; i++ {
					buf = append(buf, kgo.Message{Value: payload})
				}
				if err := w.WriteMessages(ctx, buf...); err != nil {
					log.Printf("produceFixed error: %v", err)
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

// consumeFixed reads target messages from topic with a consumer group of
// nConsumers, returning the count and elapsed time.
func consumeFixed(ctx context.Context, topic string, nConsumers int, target int64) (int64, time.Duration) {
	groupID := fmt.Sprintf("cons-%d", time.Now().UnixNano())
	var consumed int64
	var wg sync.WaitGroup
	cctx, ccancel := context.WithCancel(ctx)
	for c := 0; c < nConsumers; c++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			r := kgo.NewReader(kgo.ReaderConfig{
				Brokers:     []string{*brokers},
				GroupID:     groupID,
				Topic:       topic,
				StartOffset: kgo.FirstOffset,
				MaxWait:     time.Second,
			})
			defer r.Close()
			for cctx.Err() == nil {
				_, err := r.FetchMessage(cctx)
				if err != nil {
					if cctx.Err() == nil {
						log.Printf("consumer error: %v", err)
					}
					return
				}
				if atomic.AddInt64(&consumed, 1) >= target {
					ccancel()
					return
				}
			}
		}()
	}
	start := time.Now()
	timer := time.AfterFunc(5*time.Minute, ccancel)
	wg.Wait()
	timer.Stop()
	return atomic.LoadInt64(&consumed), time.Since(start)
}

// latencyTest measures closed-loop produce->consume latency: exactly one message
// is in flight at a time (the producer waits for the consumer to record each).
func latencyTest(ctx context.Context, topic string, payload []byte, samples int) []float64 {
	groupID := fmt.Sprintf("lat-%d", time.Now().UnixNano())
	var mu sync.Mutex
	var lats []float64
	ack := make(chan struct{}, 1)
	lctx, lcancel := context.WithCancel(ctx)
	var wg sync.WaitGroup

	wg.Add(1)
	go func() {
		defer wg.Done()
		r := kgo.NewReader(kgo.ReaderConfig{
			Brokers:     []string{*brokers},
			GroupID:     groupID,
			Topic:       topic,
			StartOffset: kgo.FirstOffset,
			MaxWait:     2 * time.Second,
		})
		defer r.Close()
		for lctx.Err() == nil {
			msg, err := r.FetchMessage(lctx)
			if err != nil {
				return
			}
			if len(msg.Value) < 8 {
				continue
			}
			ts := int64(binary.BigEndian.Uint64(msg.Value[:8]))
			latMS := float64(time.Since(time.Unix(0, ts)).Microseconds()) / 1000.0
			mu.Lock()
			lats = append(lats, latMS)
			mu.Unlock()
			select {
			case ack <- struct{}{}:
			default:
			}
		}
	}()

	w := &kgo.Writer{
		Addr:         kgo.TCP(*brokers),
		Topic:        topic,
		RequiredAcks: kgo.RequireOne,
		BatchSize:    1,
		MaxAttempts:  3,
		Async:        false,
	}
	for i := 0; i < samples; i++ {
		if lctx.Err() != nil {
			break
		}
		val := make([]byte, 8, 8+len(payload))
		binary.BigEndian.PutUint64(val, uint64(time.Now().UnixNano()))
		val = append(val, payload...)
		if err := w.WriteMessages(lctx, kgo.Message{Value: val}); err != nil {
			log.Printf("latency producer error: %v", err)
			break
		}
		select {
		case <-ack:
		case <-lctx.Done():
		}
	}
	w.Close()
	time.Sleep(300 * time.Millisecond) // let the consumer drain the last message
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
	payload := makePayload(*payloadSz)
	ctx := context.Background()
	fmt.Printf("kafkabench: brokers=%s payload=%dB duration=%s batch=%d consumers=%d\n",
		*brokers, *payloadSz, *duration, *batchSz, *nCons)

	if enabled("producer") {
		fmt.Println("\n=== Producer throughput (open-loop, synchronous batches, RequireOne, no compression) ===")
		for _, n := range []int{1, 4, 8, 16, 32} {
			total, el := producerThroughput(ctx, *topicProd, n, payload, *duration)
			rps := float64(total) / el.Seconds()
			mbps := rps * float64(*payloadSz) * 8 / 1e6
			fmt.Printf("  producers=%-3d msgs=%-11d elapsed=%-7s => %11.0f msg/s  (%.0f Mbit/s payload)\n",
				n, total, el.Round(time.Millisecond), rps, mbps)
		}
	}

	if enabled("consumer") {
		fmt.Println("\n=== Consumer throughput ===")
		fmt.Printf("  producing %d messages...\n", *consTotal)
		produced, pel := produceFixed(ctx, *topicCons, *consTotal, payload, 8)
		fmt.Printf("  produced %d in %s (%.0f msg/s)\n", produced, pel.Round(time.Millisecond), float64(produced)/pel.Seconds())
		consumed, cel := consumeFixed(ctx, *topicCons, *nCons, produced)
		rps := float64(consumed) / cel.Seconds()
		fmt.Printf("  consumed %d with %d consumers in %s => %.0f msg/s\n",
			consumed, *nCons, cel.Round(time.Millisecond), rps)
	}

	if enabled("latency") {
		fmt.Println("\n=== End-to-end latency (closed-loop produce->consume, 1 message in flight) ===")
		lats := latencyTest(ctx, *topicLat, payload, *latSamples)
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

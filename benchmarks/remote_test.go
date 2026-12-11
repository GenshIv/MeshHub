package benchmarks

import (
	"errors"
	"fmt"
	"io"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"syscall"
	"testing"
	"time"
)

// procRawTicks returns a process's cumulative user+system CPU time in kernel
// clock ticks, from /proc/<pid>/stat. The comm field (2) is parenthesized and
// may contain spaces, so fields are taken after the last ')': fields[0] is
// the state (field 3), utime is field 14 → fields[11], stime is field 15 →
// fields[12].
func procRawTicks(pid int) (float64, error) {
	data, err := os.ReadFile("/proc/" + strconv.Itoa(pid) + "/stat")
	if err != nil {
		return 0, err
	}
	s := string(data)
	cut := strings.LastIndexByte(s, ')')
	if cut < 0 {
		return 0, errors.New("malformed /proc stat: no comm terminator")
	}
	f := strings.Fields(s[cut+1:])
	if len(f) < 13 {
		return 0, errors.New("malformed /proc stat: too few fields")
	}
	utime, err1 := strconv.ParseFloat(f[11], 64)
	stime, err2 := strconv.ParseFloat(f[12], 64)
	if err1 != nil || err2 != nil {
		return 0, fmt.Errorf("parse /proc stat fields: %v / %v", err1, err2)
	}
	return utime + stime, nil
}

// procCpuSeconds returns the test process's cumulative user+system CPU time
// in seconds from getrusage. Unlike runtime/metrics /cpu/classes/*:cpu-seconds
// — which only refresh at GC pauses and read zero in between — getrusage is
// kernel-exact and always current. That makes it the only usable reference
// for converting the hub process's /proc tick deltas into CPU seconds: each
// measurement arm calibrates the tick rate from its own deltas
// (ΔselfTicks / ΔselfCpuSeconds), so no separate spin calibration is needed
// and the result is exact under any external load.
func procCpuSeconds(t *testing.T) float64 {
	t.Helper()
	var ru syscall.Rusage
	if err := syscall.Getrusage(syscall.RUSAGE_SELF, &ru); err != nil {
		t.Fatalf("getrusage: %v", err)
	}
	return float64(ru.Utime.Sec) + float64(ru.Utime.Usec)/1e6 +
		float64(ru.Stime.Sec) + float64(ru.Stime.Usec)/1e6
}

// TestTransport_RemoteHub_CleanCPU isolates the hub's own resource use. The
// meshhub binary runs as a separate process on loopback while the generator,
// the SDK clients and the responders run in the test process. Per arm, CPU
// is accounted three ways: the hub process alone (from /proc/<pid>/stat
// ticks, converted with the tick rate calibrated in-arm against exact
// getrusage CPU seconds), the whole test process (callers + responders +
// generator, also from getrusage), and delivered msg/s — so the hub's share
// of the in-process ladder's cpu_cores_equiv is read directly instead of
// inferred. The hub's allocations are not per-process readable from /proc;
// the in-process ladder's pprof attribution covers that side.
//
// The topology is deliberately smaller than the capacity ladder (4 services
// × 16 instances, W = 16/32): this test attributes CPU, it does not
// re-measure capacity. The binary is built with `go build` at test start
// (dev toolchain required) and runs with production defaults — observe
// auth, INFO logging (output discarded, records still built, exactly like
// the in-process harness baseline).
func TestTransport_RemoteHub_CleanCPU(t *testing.T) {
	requireBenchEnv(t)

	bin := filepath.Join(t.TempDir(), "meshhub")
	build := exec.Command("go", "build", "-o", bin, "meshhub/cmd/meshhub")
	build.Stderr = os.Stderr
	if err := build.Run(); err != nil {
		t.Fatalf("build hub binary: %v", err)
	}

	addr := freeAddr(t)
	cmd := exec.Command(bin)
	cmd.Env = append(os.Environ(), "MESHUB_ADDRESS="+addr)
	cmd.Stdout = io.Discard
	cmd.Stderr = io.Discard
	if err := cmd.Start(); err != nil {
		t.Fatalf("start hub binary: %v", err)
	}
	t.Cleanup(func() {
		_ = cmd.Process.Kill()
		_ = cmd.Wait()
	})
	hurl := "http://" + addr

	// Wait for readiness (the binary serves /health/ready).
	readyClient := &http.Client{Timeout: 2 * time.Second}
	readyDeadline := time.Now().Add(15 * time.Second)
	var lastErr error
	for {
		resp, err := readyClient.Get(hurl + "/health/ready")
		if err == nil {
			_, _ = io.Copy(io.Discard, resp.Body)
			resp.Body.Close()
			if resp.StatusCode == http.StatusOK {
				lastErr = nil
				break
			}
			lastErr = fmt.Errorf("status %d", resp.StatusCode)
		} else {
			lastErr = err
		}
		if time.Now().After(readyDeadline) {
			t.Fatalf("hub not ready within 15 s: %v", lastErr)
		}
		time.Sleep(50 * time.Millisecond)
	}

	pid := cmd.Process.Pid

	c := newClient(t, hurl)
	const numServices, instancesPerSvc = 4, 16
	services := make([]string, numServices)
	for i := range services {
		services[i] = fmt.Sprintf("svc-remote-%d", i)
		for inst := 0; inst < instancesPerSvc; inst++ {
			registerHealthy(t, c, services[i], fmt.Sprintf("inst-%d", inst), "echo")
			startResponder(t, c, responderOpts{
				ServiceID:  services[i],
				InstanceID: fmt.Sprintf("inst-%d", inst),
				Window:     quietPollWindow,
				AutoStart:  true,
			})
		}
	}

	// Warmup: one request so the first arm is not charged connection setup.
	runClosedLoop(t, c, loopOpts{
		SourceService:      "svc-remote-caller",
		DestinationService: services[0],
		Method:             "echo",
		Workers:            1,
		RunsPerWorker:      1,
	})

	for _, w := range []int{16, 32} {
		label := fmt.Sprintf("remotehub_w%d_individual", w)
		hubTicks0, err := procRawTicks(pid)
		if err != nil {
			t.Fatalf("%s: hub ticks: %v", label, err)
		}
		selfTicks0, err := procRawTicks(os.Getpid())
		if err != nil {
			t.Fatalf("%s: self ticks: %v", label, err)
		}
		selfCpu0 := procCpuSeconds(t)
		memBefore := readMem()
		start := time.Now()
		out := runClosedLoop(t, c, loopOpts{
			SourceService: "svc-remote-caller",
			Method:        "echo",
			Workers:       w,
			Duration:      3 * time.Second,
			DestinationFor: func(workerID, callIndex int) string {
				return services[(workerID+callIndex)%numServices]
			},
		})
		elapsed := time.Since(start)
		hubTicks1, err := procRawTicks(pid)
		if err != nil {
			t.Fatalf("%s: hub ticks: %v", label, err)
		}
		selfTicks1, err := procRawTicks(os.Getpid())
		if err != nil {
			t.Fatalf("%s: self ticks: %v", label, err)
		}
		selfCpu1 := procCpuSeconds(t)

		m := mergeOutcomes(out)
		if m.mismatch != 0 {
			t.Errorf("%s: payload echo mismatches: %d", label, m.mismatch)
		}
		// 503 destination_busy is the documented mailbox(1) rejection under
		// contention — data, not a failure (same treatment as the capacity
		// ladder). Anything else is unexpected here.
		for code, n := range m.errCodes {
			if code == "503:destination_busy" {
				continue
			}
			t.Errorf("%s: unexpected error %s: %d", label, code, n)
		}

		// In-arm tick calibration: the arm burns seconds of CPU across many
		// threads, so ΔselfTicks/ΔselfCpuSeconds is a large-sample exact
		// ticks-per-second rate; the hub's tick delta converts with it.
		dSelfTicks := selfTicks1 - selfTicks0
		dSelfCpu := selfCpu1 - selfCpu0
		if dSelfTicks <= 0 || dSelfCpu <= 0 {
			t.Fatalf("%s: arm produced no measurable CPU delta (dTicks=%v dCpu=%v)", label, dSelfTicks, dSelfCpu)
		}
		hubCPU := (hubTicks1 - hubTicks0) * dSelfCpu / dSelfTicks
		procCPU := dSelfCpu
		logMerged(t, label, m, elapsed)
		t.Logf("BENCH|%s|hub_cpu_seconds=%.3f|hub_cores=%.2f|testproc_cpu_seconds=%.3f|testproc_cores=%.2f|hub_share_of_msg=%.0fµs·core/msg|testproc_share=%.0fµs·core/msg",
			label,
			hubCPU, hubCPU/elapsed.Seconds(),
			procCPU, procCPU/elapsed.Seconds(),
			hubCPU/float64(max(m.ok, 1))*1e6,
			procCPU/float64(max(m.ok, 1))*1e6)
		logMemDelta(t, label, selfCpu0, selfCpu1, memBefore, readMem(), elapsed)
	}
}

// Package pool provides the fixed worker pool used by the batch request
// path. A Pool is a set of N workers started once at process start; each
// worker waits on the shared job channel and executes jobs to completion.
// Submitting a job never spawns a goroutine — when all workers are busy the
// submitter blocks, which is the same backpressure the batch handler
// already applies while it waits for every leg of a batch to finish.
//
// Jobs must never submit to the same pool (no nesting): a job that blocks
// on an external event (e.g. a batch leg waiting for a responder) occupies
// its worker until the event or the job's context deadline resolves, and
// queued jobs wait for a free worker. With no nesting there is no
// circular wait, so a saturated pool delays work but cannot deadlock.
package pool

import (
	"os"
	"runtime"
	"strconv"
)

// workersEnv overrides the default pool size when set to a positive
// integer. It exists to size the pool in experiments; the production
// default is GOMAXPROCS (one worker per hardware thread).
const workersEnv = "MESHUB_BATCH_POOL_WORKERS"

// Default is the process-wide pool the batch path submits to. Its workers
// are spawned once, at package initialization, and live for the process
// lifetime — they are not per-request or per-batch goroutines.
var Default = New(Size())

// Size returns the number of workers for the default pool: the
// MESHUB_BATCH_POOL_WORKERS environment variable when it holds a positive
// integer, otherwise GOMAXPROCS.
func Size() int {
	if v := os.Getenv(workersEnv); v != "" {
		if n, err := strconv.Atoi(v); err == nil && n > 0 {
			return n
		}
	}
	return runtime.GOMAXPROCS(0)
}

// Pool is a fixed set of workers waiting on a job channel.
type Pool struct {
	size int
	jobs chan func()
}

// New starts a pool with the given number of workers. The workers are
// spawned once here; Submit never creates goroutines.
func New(workers int) *Pool {
	if workers < 1 {
		workers = 1
	}
	p := &Pool{size: workers, jobs: make(chan func())}
	for i := 0; i < workers; i++ {
		go func() {
			for fn := range p.jobs {
				fn()
			}
		}()
	}
	return p
}

// Workers returns the pool size.
func (p *Pool) Workers() int { return p.size }

// Submit queues fn for execution by a worker. It blocks while every worker
// is busy with a previous job; fn runs to completion on a worker before the
// pool picks up its next job.
func (p *Pool) Submit(fn func()) {
	p.jobs <- fn
}

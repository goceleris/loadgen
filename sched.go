package loadgen

import (
	"context"
	"fmt"
	"math"
	"runtime"
	"strconv"
	"sync"
	"time"
)

// schedSpinWindow is how long before an intended time a precise wait stops
// sleeping on a timer and polls the clock instead (see waitUntil). On Linux
// the runtime turns any timer delay under 1 ms into a 1 ms epoll_wait when no
// goroutine is runnable (runtime/netpoll_epoll.go: delay < 1e6 => waitms = 1),
// and a delay d of 1 ms or more is waited in whole milliseconds, so a timer
// wakes up to about 1 ms after its deadline in an idle process
// (goceleris/loadgen#102: a 20 us timer fired 1.04 ms late at p50, a 200 us
// timer 0.86 ms late). Sleeping only until 1.5 ms before the intended time
// keeps the timer's wake-up ahead of it.
const schedSpinWindow = 1500 * time.Microsecond

// Scheduler wait names, reported as Result.SchedulerWait.
const (
	// SchedulerWaitSpin: a timer until schedSpinWindow before each tick, then
	// a yielding clock poll (runtime.Gosched between reads).
	SchedulerWaitSpin = "spin"
	// SchedulerWaitTimer: a timer for the whole wait (one reused timer per
	// scheduler goroutine). On an idle Linux runtime a sub-millisecond wait
	// can end up to about 1 ms late (see schedSpinWindow).
	SchedulerWaitTimer = "timer"
)

// The spin needs CPU the workers do not: one P polling, plus the runtime's
// spinning threads (1.25-1.75 cores measured, loadgen#102). With less than
// schedSpinMinCPUs usable CPUs, or a cgroup CPU quota under
// schedSpinMinQuota, it starves the workers instead (goceleris/loadgen#123,
// review of 8 Dec 2026, a socket server in containers: on 2 real cores one
// connection at 2k-10k/s held 0.20-0.70 of its rate with p50 0.8-3.2 s, and
// 64 connections had p99 7-10 ms against 1.3-1.6 ms; under a 1-CPU quota,
// where Go sets GOMAXPROCS to 2, p99 was 27-48 ms and 79k/s held 0.85). At 3
// usable CPUs, and at a 2-CPU quota with more CPUs to run on, the spin held
// every rate and cut one connection's p50 from about 0.7 ms to 30-120 us. It
// also needs schedSpinMinProcs Ps: at GOMAXPROCS 2 with 3 usable CPUs and the
// server in the same process, one connection's p50 rose to 0.2-1.1 ms and p99
// to 6-7 ms, against about 0.7 ms and 1.5 ms with the timer.
const (
	schedSpinMinCPUs  = 3
	schedSpinMinProcs = 3
	schedSpinMinQuota = 2.0
)

// schedWait picks the wait between ticks of a rated run and says why.
// shards is the number of scheduler goroutines, procs GOMAXPROCS, cpus the
// CPUs the process may run on (its affinity mask), quota the cgroup CPU
// quota in CPUs (0: none set). The spin is used only with one scheduler
// goroutine (rates up to SchedulerShardRate, where a run can have one or a
// few connections and an otherwise idle runtime, so a timer alone rounds
// sub-millisecond waits up to about 1 ms), GOMAXPROCS of at least
// schedSpinMinProcs (the polling goroutine holds a P the workers then share
// with one other), at least schedSpinMinCPUs usable CPUs and a quota of at
// least schedSpinMinQuota. Everything else waits on the timer. Above
// SchedulerShardRate the shards keep the timer: k polling shards would hold k
// Ps that the workers need, and at those rates many connections keep the
// network poller busy (loadgen#102 measured 2-63 us of timer lateness with a
// busy poller; an idle runtime still rounds, which the cluster calibration of
// #102 measures).
func schedWait(shards, procs, cpus int, quota float64) (precise bool, reason string) {
	q := "none"
	if quota > 0 {
		q = strconv.FormatFloat(quota, 'f', -1, 64)
	}
	switch {
	case shards != 1:
		return false, fmt.Sprintf("%d scheduler goroutines; the spin is used with one only", shards)
	case procs < schedSpinMinProcs:
		return false, fmt.Sprintf("GOMAXPROCS %d < %d", procs, schedSpinMinProcs)
	case cpus < schedSpinMinCPUs:
		return false, fmt.Sprintf("usable CPUs %d < %d", cpus, schedSpinMinCPUs)
	case quota > 0 && quota < schedSpinMinQuota:
		return false, fmt.Sprintf("cgroup CPU quota %s < %g", q, schedSpinMinQuota)
	}
	return true, fmt.Sprintf("one scheduler goroutine, usable CPUs %d, cgroup CPU quota %s, GOMAXPROCS %d", cpus, q, procs)
}

// SchedulerShardRate is the highest intended-dispatch rate one scheduler
// goroutine is asked to carry. On the amd64 bench client one goroutine could
// not keep a 300k ticks/s schedule (D757-SCHED: it emitted about 288k/s, its
// lateness grew linearly and showed up as tail latency the server did not
// cause, goceleris/celeris#757); the cost per tick is dominated by waking a
// parked worker (about 3.5 us, inferred from that slope). The ceiling depends
// on the CPU. 80k/s is a conservative margin and is the per-goroutine rate
// the verifying cluster run used (300321 rps over 4).
const SchedulerShardRate = 80000

// SchedulerShardMax bounds the number of scheduler goroutines.
const SchedulerShardMax = 32

// schedulerShards returns how many scheduler goroutines a rated run uses.
// configured == 0 selects the automatic count, ceil(rate / SchedulerShardRate)
// capped at procs (1 at and below 80k rps, so low-rate runs are exactly the old
// single goroutine); configured >= 1 forces that count (1 is the legacy
// scheduler). Both are clamped to SchedulerShardMax.
func schedulerShards(rate float64, configured, procs int) int {
	if configured > 0 {
		return min(configured, SchedulerShardMax)
	}
	c := math.Ceil(rate / SchedulerShardRate)
	if c > float64(SchedulerShardMax) {
		c = SchedulerShardMax
	}
	k := int(c)
	if procs >= 1 && k > procs {
		k = procs
	}
	return max(k, 1)
}

// rateSchedulerShards runs k scheduler goroutines over the one slot channel
// and closes it when all have returned. Goroutine j (0-based) emits the
// intended times start + (j+1)*period + i*k*period for i = 0, 1, 2, ...: the
// union over j is exactly the single-goroutine schedule start + n*period,
// n >= 1, so no intended time is added, skipped or moved. As in the single
// goroutine version a late wake-up never skips a slot (coordinated-omission
// semantics): the intended time is enqueued and the lateness is measured by
// the worker. Slots reach the channel in an order that can differ from the
// intended order (by up to k-1 periods while every shard is on time, by a late
// shard's lateness otherwise); nothing downstream depends on that order (a
// worker measures time.Since(intended) of the slot it holds).
//
// k = 1 is the single scheduler goroutine. precise selects the wait between
// ticks (see schedWait and waitUntil); it changes when a tick is
// released, never which ticks are emitted.
//
// done is closed after slots, once every shard has returned; the channel
// stays readable until drained.
func (b *Benchmarker) rateSchedulerShards(ctx context.Context, start time.Time, slots chan<- time.Time, done chan<- struct{}, k int, precise bool) {
	defer close(done)
	period := time.Duration(float64(time.Second) / b.config.Rate)
	if period <= 0 {
		closeChanIfOpen(slots)
		return
	}
	var wg sync.WaitGroup
	for j := 0; j < k; j++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			b.schedShard(ctx, start, slots, period, j, k, precise)
		}()
	}
	wg.Wait()
	// All senders have returned: the one close.
	closeChanIfOpen(slots)
}

// schedShard emits shard j's intended times. A tick whose intended time has
// passed is sent at once, so after a late wake-up every due tick goes out back
// to back with its own intended time (coordinated-omission semantics: the
// lateness is recorded by the worker, no tick is skipped).
func (b *Benchmarker) schedShard(ctx context.Context, start time.Time, slots chan<- time.Time, period time.Duration, j, k int, precise bool) {
	stride := period * time.Duration(k)
	next := start.Add(period * time.Duration(j+1))
	var t *time.Timer
	defer func() {
		if t != nil {
			t.Stop()
		}
	}()
	for b.running.Load() {
		select {
		case <-ctx.Done():
			return
		default:
		}
		if now := time.Now(); now.Before(next) {
			if !b.waitUntil(ctx, next, now, precise, &t) {
				return
			}
		}
		select {
		case <-ctx.Done():
			return
		case slots <- next:
		}
		next = next.Add(stride)
	}
}

// waitUntil blocks until next (now is before next) and reports false if the
// run ended first. *t is the shard's one timer, created on first use and reset
// after (Go 1.23 timer semantics: Reset needs no drain).
//
// Not precise (SchedulerWaitTimer): one timer for the whole wait (v1.4.15's
// timer wait, with the timer reused; a sub-ms wait can end about 1 ms late on
// an idle Linux runtime, see schedSpinWindow).
//
// Precise (SchedulerWaitSpin): the timer covers the wait up to
// schedSpinWindow before next, then the clock is polled with runtime.Gosched
// between reads, so any goroutine that is ready (a worker) runs first and the
// tick is released within a few microseconds of next. The poll costs CPU:
// 1.25-1.75 cores (one P polling plus the runtime's spinning threads; 1.44-1.72
// on 4-vCPU amd64 CI) while the period is shorter than schedSpinWindow, less
// above it. schedWait keeps it off clients too small to pay that.
func (b *Benchmarker) waitUntil(ctx context.Context, next, now time.Time, precise bool, t **time.Timer) bool {
	d := next.Sub(now)
	if precise {
		d -= schedSpinWindow
	}
	if d > 0 {
		if *t == nil {
			*t = time.NewTimer(d)
		} else {
			(*t).Reset(d)
		}
		select {
		case <-ctx.Done():
			return false
		case <-(*t).C:
		}
	}
	if !precise {
		return true
	}
	for time.Now().Before(next) {
		select {
		case <-ctx.Done():
			return false
		default:
		}
		if !b.running.Load() {
			return false
		}
		runtime.Gosched()
	}
	return true
}

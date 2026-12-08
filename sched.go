package loadgen

import (
	"context"
	"math"
	"runtime"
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

// preciseSchedWait reports whether a rated run's scheduler waits precisely
// (timer, then a yielding clock poll for the last schedSpinWindow) rather
// than on a timer alone. It does with one scheduler goroutine (rates up to
// SchedulerShardRate, where a run can have one or a few connections and an
// otherwise idle runtime, so a timer alone rounds sub-millisecond waits up to
// about 1 ms) and at least two Ps (a polling goroutine on the only P would
// keep it from polling the network). Above SchedulerShardRate the shards keep
// the timer, as in v1.4.15: k polling shards would hold k Ps that the workers
// need, and at those rates many connections keep the network poller busy
// (loadgen#102 measured 2-63 us of timer lateness with a busy poller; an idle
// runtime still rounds, which the cluster calibration of #102 measures).
func preciseSchedWait(shards, procs int) bool {
	return shards == 1 && procs >= 2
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
// ticks (see preciseSchedWait and waitUntil); it changes when a tick is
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
// Not precise: one timer for the whole wait (the v1.4.15 wait; a sub-ms wait
// can end about 1 ms late on an idle Linux runtime, see schedSpinWindow).
//
// Precise: the timer covers the wait up to schedSpinWindow before next, then
// the clock is polled with runtime.Gosched between reads, so any goroutine
// that is ready (a worker) runs first and the tick is released within a few
// microseconds of next. The poll costs CPU: about one P while the period is
// shorter than schedSpinWindow, schedSpinWindow/period of one P above it.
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

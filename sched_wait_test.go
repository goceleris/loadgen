//go:build unix

package loadgen

import (
	"context"
	"fmt"
	"math"
	"os"
	"slices"
	"sync"
	"syscall"
	"testing"
	"time"
)

// goceleris/loadgen#102, defect 2: a rated schedule waits between ticks with a
// timer, and on an otherwise idle Linux runtime a timer delay under 1 ms ends
// about 1 ms late (runtime/netpoll_epoll.go rounds it up to a 1 ms
// epoll_wait). Every tick released after such a wake-up is recorded that much
// late by its worker. The tests below measure the release lateness of each
// tick (receive time minus intended time, which is what a worker adds to the
// latency it records) for three waits:
//
//   - v1.4.15: legacySchedShard below, v1.4.15's shard loop verbatim (a new
//     timer per wait);
//   - timer: schedShard with precise=false (one reused timer per shard), the
//     wait every shard above SchedulerShardRate keeps;
//   - precise: schedShard with precise=true, the wait of the one-goroutine
//     schedule (rates up to SchedulerShardRate).
//
// darwin's kqueue takes nanosecond timeouts, so the v1.4.15 arm is only late
// on Linux; the precise arm's bounds hold on both.

// legacySchedShard is v1.4.15's schedShard, kept as the "before" arm.
func (b *Benchmarker) legacySchedShard(ctx context.Context, start time.Time, slots chan<- time.Time, period time.Duration, j, k int) {
	stride := period * time.Duration(k)
	next := start.Add(period * time.Duration(j+1))
	for b.running.Load() {
		select {
		case <-ctx.Done():
			return
		default:
		}
		if now := time.Now(); now.Before(next) {
			t := time.NewTimer(next.Sub(now))
			select {
			case <-ctx.Done():
				t.Stop()
				return
			case <-t.C:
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

type waitArm string

const (
	armLegacy  waitArm = "v1.4.15"
	armTimer   waitArm = "timer"
	armPrecise waitArm = "precise"
)

// schedRun is the outcome of one scheduler run with receivers draining it.
type schedRun struct {
	period    time.Duration
	elapsed   time.Duration   // from start to the stop
	ticks     []int           // tick numbers n received (start + n*period)
	late      []time.Duration // release lateness of each received tick
	cpu       time.Duration   // process CPU (user + system) over the run
	maxTick   int             // the highest tick received
	dueTicks  int             // ticks whose intended time is at or before the stop
	sentByEnd int             // ticks due by the stop that were received by the stop
}

func processCPU(t testing.TB) time.Duration {
	var ru syscall.Rusage
	if err := syscall.Getrusage(syscall.RUSAGE_SELF, &ru); err != nil {
		t.Fatalf("getrusage: %v", err)
	}
	return time.Duration(ru.Utime.Nano() + ru.Stime.Nano())
}

// runSched runs a k-shard schedule at rate for dur with `receivers` goroutines
// draining the slot channel (each timestamps what it receives, as a ratedWorker
// does before its request), then stops it the way Run does (running false,
// context cancelled) and returns what was received.
func runSched(t testing.TB, arm waitArm, rate float64, k, receivers int, dur time.Duration) schedRun {
	t.Helper()
	b := &Benchmarker{config: Config{Rate: rate}}
	b.running.Store(true)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	period := time.Duration(float64(time.Second) / rate)
	slots := make(chan time.Time, 1<<20)
	expect := int(rate*dur.Seconds()) + 1024

	type got struct {
		ticks []int
		late  []time.Duration
	}
	parts := make([]got, receivers)
	var rwg sync.WaitGroup
	start := time.Now().Add(2 * time.Millisecond) // the receivers are parked before the first tick
	for r := range receivers {
		parts[r].ticks = make([]int, 0, expect/receivers+64)
		parts[r].late = make([]time.Duration, 0, expect/receivers+64)
		rwg.Go(func() {
			p := &parts[r]
			for in := range slots {
				l := time.Since(in)
				p.ticks = append(p.ticks, int(in.Sub(start)/period))
				p.late = append(p.late, l)
			}
		})
	}

	cpu0 := processCPU(t)
	var swg sync.WaitGroup
	for j := range k {
		swg.Go(func() {
			switch arm {
			case armLegacy:
				b.legacySchedShard(ctx, start, slots, period, j, k)
			case armTimer:
				b.schedShard(ctx, start, slots, period, j, k, false)
			case armPrecise:
				b.schedShard(ctx, start, slots, period, j, k, true)
			}
		})
	}
	time.Sleep(time.Until(start.Add(dur)))
	stop := time.Now()
	b.running.Store(false)
	cancel()
	swg.Wait()
	cpu := processCPU(t) - cpu0
	close(slots)
	rwg.Wait()

	res := schedRun{period: period, elapsed: stop.Sub(start), cpu: cpu, dueTicks: int(stop.Sub(start) / period)}
	for _, p := range parts {
		res.ticks = append(res.ticks, p.ticks...)
		res.late = append(res.late, p.late...)
	}
	for i, n := range res.ticks {
		res.maxTick = max(res.maxTick, n)
		// received at intended + lateness; count it as sent in the window
		// only if both fall at or before the stop (the schedulers run on
		// for a moment after it, until running is false).
		if n <= res.dueTicks && start.Add(time.Duration(n)*period+res.late[i]).Compare(stop) <= 0 {
			res.sentByEnd++
		}
	}
	return res
}

func quantile(sorted []time.Duration, q float64) time.Duration {
	if len(sorted) == 0 {
		return 0
	}
	i := int(math.Ceil(q*float64(len(sorted)))) - 1
	return sorted[max(0, min(i, len(sorted)-1))]
}

func (r schedRun) lateness() (p50, p99, mx time.Duration) {
	s := slices.Clone(r.late)
	slices.Sort(s)
	return quantile(s, 0.50), quantile(s, 0.99), quantile(s, 1)
}

// gapless checks that ticks 1..maxTick were each received exactly once.
func (r schedRun) gapless(t testing.TB, label string) {
	t.Helper()
	seen := make([]bool, r.maxTick+1)
	for _, n := range r.ticks {
		if n < 1 {
			t.Fatalf("%s: tick %d is before the first intended time", label, n)
		}
		if seen[n] {
			t.Fatalf("%s: tick %d received twice", label, n)
		}
		seen[n] = true
	}
	for n := 1; n <= r.maxTick; n++ {
		if !seen[n] {
			t.Fatalf("%s: tick %d of 1..%d skipped", label, n, r.maxTick)
		}
	}
}

// TestSchedWaitLateness (loadgen#102 defect 2): one scheduler goroutine and
// one receiver at 5k, 20k and 80k ticks/s, the rates of one shard. Every arm
// must emit the whole schedule (no tick skipped or repeated, none early). The
// precise arm must release ticks on time: p50 lateness under 250 us, a quarter
// of the 1 ms the timer alone can add on an idle Linux runtime, and the shipped
// waits must not fall more than 5 ms behind. Those two timing bounds are judged
// without -race only (CI: "Scheduler rate probes (no -race)"). The v1.4.15
// and timer arms' lateness is logged, not judged: it depends on the OS (Linux
// rounds, darwin does not) and on how idle the process is.
func TestSchedWaitLateness(t *testing.T) {
	dur := 400 * time.Millisecond
	if raceEnabled {
		dur = 250 * time.Millisecond
	}
	for _, rate := range []float64{5000, 20000, 80000} {
		for _, arm := range []waitArm{armLegacy, armTimer, armPrecise} {
			label := fmt.Sprintf("%s %.0f/s", arm, rate)
			r := runSched(t, arm, rate, 1, 1, dur)
			r.gapless(t, label)
			for i, l := range r.late {
				if l < 0 {
					t.Fatalf("%s: tick %d released %v before its intended time", label, r.ticks[i], -l)
				}
			}
			p50, p99, mx := r.lateness()
			t.Logf("%-16s ticks=%6d due=%6d  lateness p50=%8v p99=%8v max=%8v  cpu=%.2f cores",
				label, len(r.ticks), r.dueTicks, p50, p99, mx, r.cpu.Seconds()/r.elapsed.Seconds())
			// The timing bounds are judged only without -race (the CI step
			// "Scheduler rate probes (no -race)" runs this test so); under
			// -race the schedule checks above still run.
			if raceEnabled {
				continue
			}
			// The shipped waits kept up: the last tick is within 5 ms of the
			// stop (a backlog would leave it further behind). The v1.4.15 arm
			// is a reference and is only logged.
			if behind := time.Duration(r.dueTicks-r.maxTick) * r.period; arm != armLegacy && behind > 5*time.Millisecond {
				t.Errorf("%s: the schedule fell %v behind (due %d, sent %d)", label, behind, r.dueTicks, r.maxTick)
			}
			if arm == armPrecise && p50 > 250*time.Microsecond {
				t.Errorf("%s: p50 lateness %v, want under 250us", label, p50)
			}
		}
	}
}

// TestShardedSchedulerHoldsRate (loadgen#102 defect 1, as v1.4.15 addressed
// it): 1024 receivers drain the one slot channel at 1.2M ticks/s, the rate of
// the cluster's fastest 1024-connection rows (saturation 1.14-1.38M; v1.4.13
// achieved 455-480k there whatever the target). The sharded schedule
// (ceil(1.2M / 80k) = 15 goroutines, forced, so the count does not depend on
// this machine's GOMAXPROCS) must have sent at least 0.9 of the ticks due at
// the stop (the defect showed as 0.38-0.77; 0.9 leaves room for tens of ms of
// shard lag at the stop on a loaded 4-vCPU runner, where CI read 0.998), and
// at least 2 scheduler goroutines must have run. The single goroutine is run
// and logged as the reference. This
// measures the scheduler and the channel only, not a request: the cluster
// calibration decides the cap with real connections.
//
// It is an opt-in probe: it needs several free CPUs and a build without
// -race, so it runs only with LOADGEN_PROBES=1, and fails (rather than skips)
// when LOADGEN_PROBES=1 meets -race. CI runs it in the "Scheduler rate probes
// (no -race)" step, which sets LOADGEN_PROBES=1.
func TestShardedSchedulerHoldsRate(t *testing.T) {
	if os.Getenv("LOADGEN_PROBES") != "1" {
		t.Skip("rate probe: opt-in with LOADGEN_PROBES=1 and no -race (CI step: Scheduler rate probes (no -race))")
	}
	if raceEnabled {
		t.Fatal("LOADGEN_PROBES=1 under -race: this probe must run without -race")
	}
	const rate = 1.2e6
	k := schedulerShards(rate, 0, 1<<10)
	if k < 2 {
		t.Fatalf("schedulerShards(1.2M) = %d: the probe needs at least 2 scheduler goroutines", k)
	}
	for _, c := range []struct {
		arm    waitArm
		shards int
	}{{armLegacy, 1}, {armTimer, 1}, {armLegacy, k}, {armTimer, k}} {
		label := fmt.Sprintf("%s k=%d", c.arm, c.shards)
		r := runSched(t, c.arm, rate, c.shards, 1024, time.Second)
		frac := float64(r.sentByEnd) / float64(r.dueTicks)
		p50, p99, mx := r.lateness()
		t.Logf("%-14s sent %7d of %7d due by the stop (%.4f)  lateness p50=%8v p99=%8v max=%8v  cpu=%.2f cores",
			label, r.sentByEnd, r.dueTicks, frac, p50, p99, mx, r.cpu.Seconds()/r.elapsed.Seconds())
		if c.shards > 1 {
			// tick n is emitted by goroutine (n-1) % k: every one of them ran
			used := map[int]bool{}
			for _, n := range r.ticks {
				used[(n-1)%c.shards] = true
			}
			if len(used) < 2 || len(used) != c.shards {
				t.Errorf("%s: ticks came from %d of %d scheduler goroutines, want all (at least 2)", label, len(used), c.shards)
			}
		}
		if c.shards > 1 && frac < 0.9 {
			t.Errorf("%s: sent %.4f of the ticks due at 1.2M/s, want at least 0.9", label, frac)
		}
	}
}

// BenchmarkRatedSchedulerCPU: the process CPU (scheduler plus one receiver)
// per wall second of a one-goroutine schedule at the rates of one shard, and
// the release lateness, for each wait. Each op is a 200 ms schedule; ns/op is
// that window and says nothing about cost: read cpu-cores and the lateness
// metrics. The 300k/s rows (4 shards) show the timer wait the shards keep.
//
//	go test -run '^$' -bench RatedSchedulerCPU -benchtime 5x .
func BenchmarkRatedSchedulerCPU(b *testing.B) {
	rows := []struct {
		rate float64
		k    int
		arms []waitArm
	}{
		{5000, 1, []waitArm{armLegacy, armPrecise}},
		{20000, 1, []waitArm{armLegacy, armPrecise}},
		{80000, 1, []waitArm{armLegacy, armPrecise}},
		{300000, 4, []waitArm{armLegacy, armTimer}},
	}
	for _, row := range rows {
		for _, arm := range row.arms {
			b.Run(fmt.Sprintf("rate=%.0f/k=%d/%s", row.rate, row.k, arm), func(b *testing.B) {
				var cpu, wall time.Duration
				var late []time.Duration
				for b.Loop() {
					r := runSched(b, arm, row.rate, row.k, 1, 200*time.Millisecond)
					cpu += r.cpu
					wall += r.elapsed
					late = append(late, r.late...)
				}
				slices.Sort(late)
				b.ReportMetric(cpu.Seconds()/wall.Seconds(), "cpu-cores")
				b.ReportMetric(float64(quantile(late, 0.5))/1e3, "late-p50-us")
				b.ReportMetric(float64(quantile(late, 0.99))/1e3, "late-p99-us")
			})
		}
	}
}

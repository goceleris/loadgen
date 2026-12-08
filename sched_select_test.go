package loadgen

import (
	"context"
	"errors"
	"fmt"
	"io/fs"
	"net/http"
	"net/http/httptest"
	"runtime"
	"strings"
	"testing"
	"time"
)

// TestSchedWaitRule: auto spins only with one scheduler goroutine, GOMAXPROCS
// >= 16, at least 16 usable CPUs and a cgroup CPU quota of at least 16 (or
// none); the timer otherwise, with the reason. The rows include the shapes
// where the #123 reviews measured the spin's tail worse than the timer's (2,
// 3 and 4 real cores; quotas of 1, 2 and 2.5 CPUs; GOMAXPROCS 2 and 3), each
// boundary at 15 and 16, and the 32-CPU cluster client.
func TestSchedWaitRule(t *testing.T) {
	cases := []struct {
		shards, procs, cpus int
		quota               float64
		spin                bool
		why                 string
	}{
		{1, 32, 32, 0, true, "usable CPUs 32, cgroup CPU quota none, GOMAXPROCS 32"},
		{1, 16, 16, 0, true, "usable CPUs 16, cgroup CPU quota none, GOMAXPROCS 16"},
		{1, 16, 16, 16, true, "cgroup CPU quota 16,"},
		{1, 32, 32, 20, true, "cgroup CPU quota 20,"},
		{1, 15, 32, 0, false, "GOMAXPROCS 15 < 16"},
		{1, 32, 15, 0, false, "usable CPUs 15 < 16"},
		{1, 32, 32, 15, false, "cgroup CPU quota 15 < 16"},
		{1, 32, 32, 15.5, false, "cgroup CPU quota 15.5 < 16"},
		// The measured losing shapes.
		{1, 3, 3, 0, false, "GOMAXPROCS 3 < 16"},        // 3 real cores
		{1, 4, 4, 0, false, "GOMAXPROCS 4 < 16"},        // 4 real cores (p999)
		{1, 3, 4, 0, false, "GOMAXPROCS 3 < 16"},        // 4 real cores, GOMAXPROCS 3
		{1, 3, 8, 2.5, false, "GOMAXPROCS 3 < 16"},      // a 2.5-CPU quota
		{1, 16, 32, 2.5, false, "cgroup CPU quota 2.5"}, // the same quota, GOMAXPROCS raised
		{1, 2, 8, 1, false, "GOMAXPROCS 2 < 16"},        // a 1-CPU quota
		{1, 2, 2, 0, false, "GOMAXPROCS 2 < 16"},        // 2 real cores
		{1, 32, 2, 0, false, "usable CPUs 2 < 16"},
		{1, 1, 8, 0, false, "GOMAXPROCS 1 < 16"},
		{4, 32, 32, 0, false, "4 scheduler goroutines"},
		{2, 32, 32, 0, false, "2 scheduler goroutines"},
	}
	for _, c := range cases {
		spin, why := schedWait(c.shards, c.procs, c.cpus, c.quota)
		if spin != c.spin || !strings.Contains(why, c.why) {
			t.Errorf("schedWait(%d, %d, %d, %v) = %v, %q; want %v, containing %q", c.shards, c.procs, c.cpus, c.quota, spin, why, c.spin, c.why)
		}
	}
}

// TestPickSchedWait: the flag's three values. auto (and "") is the rule with
// "auto: " before its reason; spin and timer force that wait on any client
// shape and any goroutine count, with the reason "forced by the flag".
func TestPickSchedWait(t *testing.T) {
	shapes := []struct {
		shards, procs, cpus int
		quota               float64
	}{
		{1, 32, 32, 0}, {1, 2, 2, 0}, {1, 4, 4, 0}, {1, 2, 8, 1}, {4, 32, 32, 0},
	}
	for _, s := range shapes {
		ruleSpin, ruleWhy := schedWait(s.shards, s.procs, s.cpus, s.quota)
		for _, c := range []struct {
			mode, why string
			spin      bool
		}{
			{"", "auto: " + ruleWhy, ruleSpin},
			{SchedulerWaitAuto, "auto: " + ruleWhy, ruleSpin},
			{SchedulerWaitSpin, "forced by the flag", true},
			{SchedulerWaitTimer, "forced by the flag", false},
		} {
			spin, why := pickSchedWait(c.mode, s.shards, s.procs, s.cpus, s.quota)
			if spin != c.spin || why != c.why {
				t.Errorf("pickSchedWait(%q, %v) = %v, %q; want %v, %q", c.mode, s, spin, why, c.spin, c.why)
			}
		}
	}
	for _, w := range []string{"", SchedulerWaitAuto, SchedulerWaitSpin, SchedulerWaitTimer} {
		if err := (Config{URL: "http://127.0.0.1:1/", Method: "GET", Duration: time.Second, Connections: 1, Workers: 1, Rate: 10, SchedulerWait: w}).Validate(); err != nil {
			t.Errorf("SchedulerWait %q: %v", w, err)
		}
	}
	for _, w := range []string{"Spin", "precise", "sleep", " auto"} {
		if err := (Config{URL: "http://127.0.0.1:1/", Method: "GET", Duration: time.Second, Connections: 1, Workers: 1, Rate: 10, SchedulerWait: w}).Validate(); err == nil || !strings.Contains(err.Error(), "SchedulerWait") {
			t.Errorf("SchedulerWait %q: %v, want a SchedulerWait validation error", w, err)
		}
	}
	if forcedSchedWait(SchedulerWaitSpin) != SchedulerWaitSpin || forcedSchedWait(SchedulerWaitTimer) != SchedulerWaitTimer ||
		forcedSchedWait(SchedulerWaitAuto) != "" || forcedSchedWait("") != "" {
		t.Error("forcedSchedWait: want spin and timer forwarded, auto and empty not")
	}
}

// TestRatedRunSchedWaitFlag: a real rated run reports the wait the flag asked
// for, with the reason, for each of the three values.
func TestRatedRunSchedWaitFlag(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		_, _ = w.Write([]byte("OK"))
	}))
	defer srv.Close()
	autoSpin, autoWhy := schedWait(1, runtime.GOMAXPROCS(0), usableCPUs(), cgroupCPUQuota())
	autoWait := SchedulerWaitTimer
	if autoSpin {
		autoWait = SchedulerWaitSpin
	}
	for _, c := range []struct{ mode, wait, why string }{
		{SchedulerWaitAuto, autoWait, "auto: " + autoWhy},
		{SchedulerWaitSpin, SchedulerWaitSpin, "forced by the flag"},
		{SchedulerWaitTimer, SchedulerWaitTimer, "forced by the flag"},
	} {
		b, err := New(Config{URL: srv.URL, Method: "GET", Duration: 300 * time.Millisecond, Connections: 1, Workers: 1, Rate: 500, SchedulerWait: c.mode})
		if err != nil {
			t.Fatal(err)
		}
		res, err := b.Run(context.Background())
		if err != nil {
			t.Fatal(err)
		}
		if res.SchedulerWait != c.wait || res.SchedulerWaitReason != c.why {
			t.Errorf("-sched-wait %s: Result wait %q (%q), want %q (%q)", c.mode, res.SchedulerWait, res.SchedulerWaitReason, c.wait, c.why)
		}
		if res.Requests == 0 {
			t.Errorf("-sched-wait %s: no requests", c.mode)
		}
	}
}

func fakeFS(files map[string]string) func(string) ([]byte, error) {
	return func(p string) ([]byte, error) {
		if s, ok := files[p]; ok {
			return []byte(s), nil
		}
		return nil, fs.ErrNotExist
	}
}

// TestCgroupQuotaFrom: cgroup v2 and v1 quota reading, the tightest along the
// path, none when unset.
func TestCgroupQuotaFrom(t *testing.T) {
	cases := []struct {
		name, self string
		files      map[string]string
		want       float64
	}{
		{"v2 container, 1 CPU", "0::/\n", map[string]string{"/sys/fs/cgroup/cpu.max": "100000 100000\n"}, 1},
		{"v2 container, 2.5 CPUs", "0::/\n", map[string]string{"/sys/fs/cgroup/cpu.max": "250000 100000\n"}, 2.5},
		{"v2 no quota", "0::/\n", map[string]string{"/sys/fs/cgroup/cpu.max": "max 100000\n"}, 0},
		{"v2 no file", "0::/\n", map[string]string{}, 0},
		{"v2 nested, the parent is tighter", "0::/a/b\n", map[string]string{
			"/sys/fs/cgroup/a/b/cpu.max": "400000 100000", "/sys/fs/cgroup/a/cpu.max": "150000 100000", "/sys/fs/cgroup/cpu.max": "max 100000"}, 1.5},
		{"v2 path not visible (no cgroup namespace)", "0::/docker/abc\n", map[string]string{"/sys/fs/cgroup/cpu.max": "200000 100000"}, 2},
		{"v1 cpu,cpuacct", "12:memory:/x\n4:cpu,cpuacct:/\n", map[string]string{
			"/sys/fs/cgroup/cpu,cpuacct/cpu.cfs_quota_us": "100000", "/sys/fs/cgroup/cpu,cpuacct/cpu.cfs_period_us": "100000"}, 1},
		{"v1 unlimited", "4:cpuacct,cpu:/\n", map[string]string{
			"/sys/fs/cgroup/cpu/cpu.cfs_quota_us": "-1", "/sys/fs/cgroup/cpu/cpu.cfs_period_us": "100000"}, 0},
		{"garbage", "nonsense\n", map[string]string{}, 0},
	}
	for _, c := range cases {
		if got := cgroupQuotaFrom(c.self, fakeFS(c.files)); got != c.want {
			t.Errorf("%s: quota %v, want %v", c.name, got, c.want)
		}
	}
	if parseCPUMax("garbage") != 0 || parseCPUMax("0 100000") != 0 {
		t.Error("parseCPUMax: want 0 for an unparsable or zero quota")
	}
	if !errors.Is(func() error { _, err := fakeFS(nil)("/x"); return err }(), fs.ErrNotExist) {
		t.Error("fakeFS: want ErrNotExist")
	}
}

// TestRatedRunSocketServerSmallProcs: a real rated run (Run, one connection,
// auto wait) against a socket server at GOMAXPROCS 2 and 3 holds its
// schedule, names the wait auto picks, and, when auto picks the spin, has a
// p99 no worse than a forced-timer run of the same case plus 1 ms. In the
// #123 reviews the spin at 2 real cores held 0.20-0.70 of the rate with p50
// 0.8-3.2 s; on a rule that spins at GOMAXPROCS 2 (the first head's) this
// test's own spin cases read p99 3.4-14.6 ms against the timer's 1.4-1.6 ms
// with ratio and p50 still passing, which the p99 bound fails. Auto takes the
// timer at GOMAXPROCS 2 and 3, so the timer run is made only when auto spins.
func TestRatedRunSocketServerSmallProcs(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		_, _ = w.Write([]byte("OK"))
	}))
	defer srv.Close()
	rates := []float64{2000, 10000}
	if raceEnabled {
		rates = rates[:1] // one connection under the race detector cannot carry 10k/s
	}
	run := func(t *testing.T, rate float64, wait string) *Result {
		t.Helper()
		b, err := New(Config{URL: srv.URL, Method: "GET", Duration: 2 * time.Second, Connections: 1, Workers: 1, Rate: rate, SchedulerWait: wait})
		if err != nil {
			t.Fatal(err)
		}
		res, err := b.Run(context.Background())
		if err != nil {
			t.Fatal(err)
		}
		return res
	}
	for _, procs := range []int{2, 3} {
		for _, rate := range rates {
			t.Run(fmt.Sprintf("GOMAXPROCS=%d/rate=%.0f", procs, rate), func(t *testing.T) {
				old := runtime.GOMAXPROCS(procs)
				defer runtime.GOMAXPROCS(old)
				wantSpin, wantWhy := pickSchedWait(SchedulerWaitAuto, 1, procs, usableCPUs(), cgroupCPUQuota())
				res := run(t, rate, SchedulerWaitAuto)
				ratio := res.RequestsPerSec / rate
				t.Logf("wait=%s (%s) ratio=%.4f p50=%v p99=%v", res.SchedulerWait, res.SchedulerWaitReason, ratio, res.Latency.P50, res.Latency.P99)
				want := SchedulerWaitTimer
				if wantSpin {
					want = SchedulerWaitSpin
				}
				if res.SchedulerWait != want || res.SchedulerWaitReason != wantWhy {
					t.Errorf("Result wait %q (%q), want %q (%q)", res.SchedulerWait, res.SchedulerWaitReason, want, wantWhy)
				}
				if ratio < 0.9 {
					t.Errorf("held %.4f of %.0f/s, want at least 0.9", ratio, rate)
				}
				if res.Latency.P50 > 50*time.Millisecond {
					t.Errorf("p50 %v, want under 50ms (a starved schedule reads hundreds of ms)", res.Latency.P50)
				}
				if res.SchedulerWait != SchedulerWaitSpin {
					return // the timer itself: nothing to compare against
				}
				ref := run(t, rate, SchedulerWaitTimer)
				t.Logf("timer reference: ratio=%.4f p50=%v p99=%v", ref.RequestsPerSec/rate, ref.Latency.P50, ref.Latency.P99)
				if bound := ref.Latency.P99 + time.Millisecond; res.Latency.P99 > bound {
					t.Errorf("auto picked the spin and its p99 %v is above the timer's %v plus 1ms: the rule spins on a client too small for it", res.Latency.P99, ref.Latency.P99)
				}
			})
		}
	}
}

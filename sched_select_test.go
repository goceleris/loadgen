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

// TestSchedWaitRule: the spin only with one scheduler goroutine, GOMAXPROCS
// >= 3, at least 3 usable CPUs and a cgroup CPU quota of at least 2 (or
// none); the timer otherwise, with the reason (goceleris/loadgen#123 review:
// 2 real cores, or a 1-CPU quota where Go sets GOMAXPROCS to 2, starved the
// workers; GOMAXPROCS 2 on 3 CPUs raised one connection's p99 to 6-7 ms).
func TestSchedWaitRule(t *testing.T) {
	cases := []struct {
		shards, procs, cpus int
		quota               float64
		spin                bool
		why                 string
	}{
		{1, 32, 32, 0, true, "usable CPUs 32, cgroup CPU quota none, GOMAXPROCS 32"},
		{1, 3, 3, 0, true, "usable CPUs 3"},
		{1, 4, 8, 2, true, "cgroup CPU quota 2,"},
		{1, 2, 8, 2, false, "GOMAXPROCS 2 < 3"},
		{1, 2, 3, 0, false, "GOMAXPROCS 2 < 3"},
		{1, 3, 2, 0, false, "usable CPUs 2 < 3"},
		{1, 8, 8, 1, false, "cgroup CPU quota 1 < 2"},
		{1, 8, 8, 1.5, false, "cgroup CPU quota 1.5 < 2"},
		{1, 1, 8, 0, false, "GOMAXPROCS 1 < 3"},
		{1, 4, 1, 0, false, "usable CPUs 1 < 3"},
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

// TestRatedRunSocketServerSmallProcs: a real rated run (Run, one connection)
// against a socket server at GOMAXPROCS 2 and 3 holds its schedule with the
// wait the rule picks on this machine, and the Result names that wait. In the
// #123 review the spin at 2 real cores held 0.20-0.70 of the rate with p50
// 0.8-3.2 s; the timer wait held 0.9997 with p50 about 0.7 ms.
func TestRatedRunSocketServerSmallProcs(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		_, _ = w.Write([]byte("OK"))
	}))
	defer srv.Close()
	rates := []float64{2000, 10000}
	if raceEnabled {
		rates = rates[:1] // one connection under the race detector cannot carry 10k/s
	}
	for _, procs := range []int{2, 3} {
		for _, rate := range rates {
			t.Run(fmt.Sprintf("GOMAXPROCS=%d/rate=%.0f", procs, rate), func(t *testing.T) {
				old := runtime.GOMAXPROCS(procs)
				defer runtime.GOMAXPROCS(old)
				wantSpin, wantWhy := schedWait(1, procs, usableCPUs(), cgroupCPUQuota())
				b, err := New(Config{URL: srv.URL, Method: "GET", Duration: 2 * time.Second, Connections: 1, Workers: 1, Rate: rate})
				if err != nil {
					t.Fatal(err)
				}
				res, err := b.Run(context.Background())
				if err != nil {
					t.Fatal(err)
				}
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
			})
		}
	}
}

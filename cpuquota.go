package loadgen

import (
	"path"
	"strconv"
	"strings"
)

// cgroupQuotaFrom returns the tightest cgroup CPU quota, in CPUs, that
// applies to the process whose /proc/self/cgroup is procSelfCgroup, reading
// cgroup files through read. 0 means no quota is set (or none could be read).
//
// cgroup v2 ("0::/path"): cpu.max ("max 100000" or "<quota> <period>") of the
// process's cgroup and of every parent up to /sys/fs/cgroup; a container with
// its own cgroup namespace sees its cgroup as /sys/fs/cgroup itself, one
// without sees a path that does not exist there and falls through to the
// root's file. cgroup v1 (a "cpu" controller line): cpu.cfs_quota_us /
// cpu.cfs_period_us along the same walk under /sys/fs/cgroup/cpu,cpuacct and
// /sys/fs/cgroup/cpu.
func cgroupQuotaFrom(procSelfCgroup string, read func(string) ([]byte, error)) float64 {
	best := 0.0
	take := func(q float64) {
		if q > 0 && (best == 0 || q < best) {
			best = q
		}
	}
	for line := range strings.SplitSeq(procSelfCgroup, "\n") {
		parts := strings.SplitN(strings.TrimSpace(line), ":", 3)
		if len(parts) != 3 {
			continue
		}
		ctrls, p := parts[1], parts[2]
		if ctrls == "" { // cgroup v2
			for _, dir := range walkUp("/sys/fs/cgroup", p) {
				if b, err := read(dir + "/cpu.max"); err == nil {
					take(parseCPUMax(string(b)))
				}
			}
			continue
		}
		isCPU := false
		for c := range strings.SplitSeq(ctrls, ",") {
			if c == "cpu" {
				isCPU = true
			}
		}
		if !isCPU {
			continue
		}
		for _, mnt := range []string{"/sys/fs/cgroup/cpu,cpuacct", "/sys/fs/cgroup/cpu"} {
			for _, dir := range walkUp(mnt, p) {
				qb, err1 := read(dir + "/cpu.cfs_quota_us")
				pb, err2 := read(dir + "/cpu.cfs_period_us")
				if err1 != nil || err2 != nil {
					continue
				}
				q, e1 := strconv.ParseFloat(strings.TrimSpace(string(qb)), 64)
				per, e2 := strconv.ParseFloat(strings.TrimSpace(string(pb)), 64)
				if e1 == nil && e2 == nil && q > 0 && per > 0 {
					take(q / per)
				}
			}
		}
	}
	return best
}

// walkUp lists root+p and each of its parents down to root itself.
func walkUp(root, p string) []string {
	p = path.Clean("/" + p)
	var out []string
	for {
		out = append(out, path.Join(root, p))
		if p == "/" {
			return out
		}
		p = path.Dir(p)
	}
}

// parseCPUMax reads a cgroup v2 cpu.max ("<quota|max> <period>") as CPUs; 0
// for "max" (no quota) or anything it cannot parse.
func parseCPUMax(s string) float64 {
	f := strings.Fields(s)
	if len(f) != 2 || f[0] == "max" {
		return 0
	}
	q, err1 := strconv.ParseFloat(f[0], 64)
	per, err2 := strconv.ParseFloat(f[1], 64)
	if err1 != nil || err2 != nil || q <= 0 || per <= 0 {
		return 0
	}
	return q / per
}

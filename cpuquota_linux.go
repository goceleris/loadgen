//go:build linux

package loadgen

import (
	"math/bits"
	"os"
	"runtime"
	"syscall"
	"unsafe"
)

// usableCPUs is the number of CPUs in the process's affinity mask
// (sched_getaffinity), read when called; runtime.NumCPU() if it cannot be read.
func usableCPUs() int {
	var mask [16]uint64 // 1024 CPUs
	n, _, e := syscall.RawSyscall(syscall.SYS_SCHED_GETAFFINITY, 0, uintptr(len(mask)*8), uintptr(unsafe.Pointer(&mask[0])))
	if e != 0 {
		return runtime.NumCPU()
	}
	c := 0
	for i := 0; i < int(n)/8 && i < len(mask); i++ {
		c += bits.OnesCount64(mask[i])
	}
	if c == 0 {
		return runtime.NumCPU()
	}
	return c
}

// cgroupCPUQuota is the tightest cgroup CPU quota of the process in CPUs, 0
// when none is set (see cgroupQuotaFrom).
func cgroupCPUQuota() float64 {
	b, err := os.ReadFile("/proc/self/cgroup")
	if err != nil {
		return 0
	}
	return cgroupQuotaFrom(string(b), os.ReadFile)
}

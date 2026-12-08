//go:build !linux

package loadgen

import "runtime"

// usableCPUs is runtime.NumCPU() off Linux.
func usableCPUs() int { return runtime.NumCPU() }

// cgroupCPUQuota is 0 (no quota) off Linux.
func cgroupCPUQuota() float64 { return 0 }

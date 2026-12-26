// Package sim implements FaaST-Q's deterministic, pure-Go discrete-event
// simulation engine. All time progression uses an injected virtual Clock and
// all randomness uses explicit seeded math/rand/v2 instances—never time.Now()
// or package-global RNG.
package sim

import "fmt"

// Clock provides the current virtual simulation timestamp in nanoseconds.
type Clock interface {
	Now() int64
}

// VirtualClock is a monotonically non-decreasing simulation clock driven by
// the discrete-event engine.
type VirtualClock struct {
	nowNs int64
}

// NewVirtualClock creates a VirtualClock initialized at startNs.
func NewVirtualClock(startNs int64) *VirtualClock {
	return &VirtualClock{nowNs: startNs}
}

// Now returns the current virtual timestamp in nanoseconds.
func (c *VirtualClock) Now() int64 {
	return c.nowNs
}

// AdvanceTo moves the clock forward to ts. It panics if ts < c.nowNs to catch
// causality violations in event scheduling immediately.
func (c *VirtualClock) AdvanceTo(ts int64) {
	if ts < c.nowNs {
		panic(fmt.Sprintf("sim: virtual clock cannot move backwards from %d to %d", c.nowNs, ts))
	}
	c.nowNs = ts
}

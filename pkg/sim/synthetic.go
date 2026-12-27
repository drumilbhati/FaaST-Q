package sim

import (
	"errors"
	"fmt"
	"math"
	"math/rand/v2"
	"time"

	"faastq/pkg/scheduler"
)

// ZipfConfig parameterizes a deterministic open-loop Poisson workload with
// Zipfian function popularity skew and heterogeneous 2019 memory tiers.
type ZipfConfig struct {
	NumFunctions    uint32        // Distinct functions in catalog (default 64, must be >= 2).
	NumRequests     int           // Number of invocations to generate (default 10000).
	ArrivalRateRPS  float64       // Mean Poisson arrival rate in requests/second (default 100).
	ZipfS           float64       // Zipf exponent > 1.0 (default 1.2).
	ZipfV           float64       // Zipf offset >= 1.0 (default 1.0).
	MinExecDuration time.Duration // Minimum per-function base execution duration (default 20ms).
	MaxExecDuration time.Duration // Maximum per-function base execution duration (default 250ms).
	MemoryDist      *MemoryDist   // Memory tier distribution (default DefaultAzure2019MemoryDist).
	Seed            uint64        // Arrival & popularity PRNG seed.
	MemSeed         uint64        // Optional separate memory tier seed (0 derives from Seed).
}

func (c *ZipfConfig) normalize() error {
	if c.NumFunctions == 0 {
		c.NumFunctions = 64
	}
	if c.NumFunctions < 2 {
		return errors.New("sim: ZipfConfig.NumFunctions must be >= 2")
	}
	if c.NumRequests == 0 {
		c.NumRequests = 10000
	}
	if c.NumRequests < 0 {
		return errors.New("sim: ZipfConfig.NumRequests must be > 0")
	}
	if c.ArrivalRateRPS == 0 {
		c.ArrivalRateRPS = 100.0
	}
	if c.ArrivalRateRPS <= 0 || math.IsNaN(c.ArrivalRateRPS) || math.IsInf(c.ArrivalRateRPS, 0) {
		return errors.New("sim: ZipfConfig.ArrivalRateRPS must be finite and > 0")
	}
	if c.ZipfS == 0 {
		c.ZipfS = 1.2
	}
	if math.IsNaN(c.ZipfS) || math.IsInf(c.ZipfS, 0) || c.ZipfS <= 1.0 {
		return errors.New("sim: ZipfConfig.ZipfS must be finite and > 1.0")
	}
	if c.ZipfV == 0 {
		c.ZipfV = 1.0
	}
	if math.IsNaN(c.ZipfV) || math.IsInf(c.ZipfV, 0) || c.ZipfV < 1.0 {
		return errors.New("sim: ZipfConfig.ZipfV must be finite and >= 1.0")
	}
	if c.MinExecDuration <= 0 {
		c.MinExecDuration = 20 * time.Millisecond
	}
	if c.MaxExecDuration <= 0 {
		c.MaxExecDuration = 250 * time.Millisecond
	}
	if c.MinExecDuration > c.MaxExecDuration {
		return fmt.Errorf("sim: ZipfConfig.MinExecDuration (%v) > MaxExecDuration (%v)", c.MinExecDuration, c.MaxExecDuration)
	}
	if c.MemoryDist == nil {
		c.MemoryDist = DefaultAzure2019MemoryDist()
	}
	return nil
}

// GenerateZipfTrace generates a deterministic open-loop trace with Zipfian
// function popularity skew and exponential (Poisson) inter-arrival times.
func GenerateZipfTrace(cfg ZipfConfig) (*Trace, error) {
	if err := cfg.normalize(); err != nil {
		return nil, err
	}

	rng := newSeededRNG(cfg.Seed)
	memSeed := cfg.MemSeed
	if memSeed == 0 {
		memSeed = cfg.Seed ^ 0xa5a5a5a5a5a5a5a5
	}
	memRNG := newSeededRNG(memSeed)

	catalogMem, catalogExec := buildFunctionCatalog(cfg.NumFunctions, cfg.MinExecDuration, cfg.MaxExecDuration, cfg.MemoryDist, memRNG)

	zipf := rand.NewZipf(rng, cfg.ZipfS, cfg.ZipfV, uint64(cfg.NumFunctions-1))
	if zipf == nil {
		return nil, errors.New("sim: failed to construct Zipf generator")
	}

	reqs := make([]scheduler.Request, cfg.NumRequests)
	seen := make(map[uint32]uint32, cfg.NumFunctions)
	var workingSetMB uint64

	var nowSec float64
	for i := 0; i < cfg.NumRequests; i++ {
		if i > 0 {
			nowSec += rng.ExpFloat64() / cfg.ArrivalRateRPS
		}
		fnID := uint32(zipf.Uint64())
		mem := catalogMem[fnID]
		if _, ok := seen[fnID]; !ok {
			seen[fnID] = mem
			workingSetMB += uint64(mem)
		}
		reqs[i] = scheduler.Request{
			ArrivalNs:    int64(math.Round(nowSec * 1e9)),
			ExecDuration: jitterDuration(catalogExec[fnID], rng),
			FnID:         fnID,
			MemReqMB:     mem,
		}
	}

	return &Trace{
		Requests:        reqs,
		FnMemoryMB:      seen,
		WorkingSetMB:    workingSetMB,
		UniqueFunctions: uint32(len(seen)),
	}, nil
}

// RegimePhase defines one stage of a multi-regime workload (Steady, Rising, Bursty).
type RegimePhase struct {
	Name       string
	Duration   time.Duration
	StartRPS   float64
	EndRPS     float64 // Optional; if <= 0, phase holds constant at StartRPS.
}

// DefaultRegimePhases returns a canonical Steady -> Rising -> Bursty -> Steady
// traffic transition sequence for testing adaptive scheduling and Coach regimes.
func DefaultRegimePhases() []RegimePhase {
	return []RegimePhase{
		{Name: "steady", Duration: 120 * time.Second, StartRPS: 50},
		{Name: "rising", Duration: 120 * time.Second, StartRPS: 50, EndRPS: 250},
		{Name: "bursty", Duration: 60 * time.Second, StartRPS: 500},
		{Name: "recovery", Duration: 120 * time.Second, StartRPS: 50},
	}
}

// RegimeConfig parameterizes a multi-phase open-loop workload with steady,
// rising, and bursty traffic transitions.
type RegimeConfig struct {
	NumFunctions    uint32
	Phases          []RegimePhase
	ZipfS           float64
	ZipfV           float64
	MinExecDuration time.Duration
	MaxExecDuration time.Duration
	MemoryDist      *MemoryDist
	Seed            uint64
	MemSeed         uint64
}

func (c *RegimeConfig) normalize() error {
	if c.NumFunctions == 0 {
		c.NumFunctions = 64
	}
	if c.NumFunctions < 2 {
		return errors.New("sim: RegimeConfig.NumFunctions must be >= 2")
	}
	if len(c.Phases) == 0 {
		c.Phases = DefaultRegimePhases()
	}
	for i, p := range c.Phases {
		if p.Duration <= 0 {
			return fmt.Errorf("sim: RegimeConfig.Phases[%d] (%q) duration must be > 0", i, p.Name)
		}
		if p.StartRPS <= 0 || math.IsNaN(p.StartRPS) || math.IsInf(p.StartRPS, 0) {
			return fmt.Errorf("sim: RegimeConfig.Phases[%d] (%q) StartRPS must be finite and > 0", i, p.Name)
		}
		if p.EndRPS < 0 || math.IsNaN(p.EndRPS) || math.IsInf(p.EndRPS, 0) {
			return fmt.Errorf("sim: RegimeConfig.Phases[%d] (%q) EndRPS must be finite and >= 0", i, p.Name)
		}
	}
	if c.ZipfS == 0 {
		c.ZipfS = 1.2
	}
	if math.IsNaN(c.ZipfS) || math.IsInf(c.ZipfS, 0) || c.ZipfS <= 1.0 {
		return errors.New("sim: RegimeConfig.ZipfS must be finite and > 1.0")
	}
	if c.ZipfV == 0 {
		c.ZipfV = 1.0
	}
	if math.IsNaN(c.ZipfV) || math.IsInf(c.ZipfV, 0) || c.ZipfV < 1.0 {
		return errors.New("sim: RegimeConfig.ZipfV must be finite and >= 1.0")
	}
	if c.MinExecDuration <= 0 {
		c.MinExecDuration = 20 * time.Millisecond
	}
	if c.MaxExecDuration <= 0 {
		c.MaxExecDuration = 250 * time.Millisecond
	}
	if c.MinExecDuration > c.MaxExecDuration {
		return fmt.Errorf("sim: RegimeConfig.MinExecDuration (%v) > MaxExecDuration (%v)", c.MinExecDuration, c.MaxExecDuration)
	}
	if c.MemoryDist == nil {
		c.MemoryDist = DefaultAzure2019MemoryDist()
	}
	return nil
}

// GenerateRegimeTrace generates a deterministic open-loop inhomogeneous Poisson
// trace spanning steady, rising, and bursty phases via Lewis-Shedler thinning.
func GenerateRegimeTrace(cfg RegimeConfig) (*Trace, error) {
	if err := cfg.normalize(); err != nil {
		return nil, err
	}

	rng := newSeededRNG(cfg.Seed)
	memSeed := cfg.MemSeed
	if memSeed == 0 {
		memSeed = cfg.Seed ^ 0xa5a5a5a5a5a5a5a5
	}
	memRNG := newSeededRNG(memSeed)

	catalogMem, catalogExec := buildFunctionCatalog(cfg.NumFunctions, cfg.MinExecDuration, cfg.MaxExecDuration, cfg.MemoryDist, memRNG)
	zipf := rand.NewZipf(rng, cfg.ZipfS, cfg.ZipfV, uint64(cfg.NumFunctions-1))
	if zipf == nil {
		return nil, errors.New("sim: failed to construct Zipf generator")
	}

	var reqs []scheduler.Request
	seen := make(map[uint32]uint32, cfg.NumFunctions)
	var workingSetMB uint64

	var phaseStartSec float64
	for _, p := range cfg.Phases {
		durSec := p.Duration.Seconds()
		endRPS := p.EndRPS
		if endRPS <= 0 {
			endRPS = p.StartRPS
		}
		maxRPS := math.Max(p.StartRPS, endRPS)

		var t float64
		for {
			t += rng.ExpFloat64() / maxRPS
			if t >= durSec {
				break
			}
			// Linear instantaneous rate lambda(t) with thinning acceptance prob lambda(t)/maxRPS.
			frac := t / durSec
			rate := p.StartRPS + frac*(endRPS-p.StartRPS)
			if rate < maxRPS && rng.Float64() > rate/maxRPS {
				continue
			}

			fnID := uint32(zipf.Uint64())
			mem := catalogMem[fnID]
			if _, ok := seen[fnID]; !ok {
				seen[fnID] = mem
				workingSetMB += uint64(mem)
			}
			reqs = append(reqs, scheduler.Request{
				ArrivalNs:    int64(math.Round((phaseStartSec + t) * 1e9)),
				ExecDuration: jitterDuration(catalogExec[fnID], rng),
				FnID:         fnID,
				MemReqMB:     mem,
			})
		}
		phaseStartSec += durSec
	}

	if len(reqs) == 0 {
		return nil, errors.New("sim: GenerateRegimeTrace produced zero requests")
	}

	return &Trace{
		Requests:        reqs,
		FnMemoryMB:      seen,
		WorkingSetMB:    workingSetMB,
		UniqueFunctions: uint32(len(seen)),
	}, nil
}

// InjectFlashBurst applies an open-loop flash-crowd spike multiplier beta (>= 1)
// across the window [startNs, startNs + durationNs] on any Trace (real Azure or
// synthetic) by compressing inter-arrival gaps by 1/beta:
//
//	t'_i = t_s + (t_i - t_s) / beta
//
// while leaving timestamps outside [t_s, t_e] unchanged (docs/EVALUATION_METHODOLOGY.md §3.3).
func InjectFlashBurst(tr *Trace, startNs, durationNs int64, beta float64) error {
	if tr == nil {
		return errors.New("sim: InjectFlashBurst trace must not be nil")
	}
	if startNs < 0 {
		return errors.New("sim: InjectFlashBurst startNs must be >= 0")
	}
	if durationNs <= 0 {
		return errors.New("sim: InjectFlashBurst durationNs must be > 0")
	}
	if beta < 1.0 || math.IsNaN(beta) || math.IsInf(beta, 0) {
		return errors.New("sim: InjectFlashBurst beta must be finite and >= 1.0")
	}
	if beta == 1.0 {
		return nil
	}

	endNs := startNs + durationNs
	for i := range tr.Requests {
		t := tr.Requests[i].ArrivalNs
		if t >= startNs && t <= endNs {
			compressed := startNs + int64(math.Round(float64(t-startNs)/beta))
			tr.Requests[i].ArrivalNs = compressed
		}
	}
	return nil
}

// ComputeWorkerRAMMB computes the per-worker fixed memory ceiling (MB) for a
// target RAM oversubscription ratio rho_os (e.g., 1.0, 1.5, 2.0, 3.0) according
// to docs/EVALUATION_METHODOLOGY.md §3.3:
//
//	sum_w RAM_max(w) = WorkingSetMB / oversubRatio
func ComputeWorkerRAMMB(workingSetMB uint64, workers uint32, oversubRatio float64) (uint64, error) {
	if workingSetMB == 0 {
		return 0, errors.New("sim: workingSetMB must be > 0")
	}
	if workers == 0 {
		return 0, errors.New("sim: workers must be > 0")
	}
	if oversubRatio <= 0 || math.IsNaN(oversubRatio) || math.IsInf(oversubRatio, 0) {
		return 0, errors.New("sim: oversubRatio must be finite and > 0")
	}
	perWorker := math.Ceil(float64(workingSetMB) / (oversubRatio * float64(workers)))
	if perWorker < 1 {
		perWorker = 1
	}
	return uint64(perWorker), nil
}

func buildFunctionCatalog(
	numFns uint32,
	minExec, maxExec time.Duration,
	dist *MemoryDist,
	rng *rand.Rand,
) ([]uint32, []time.Duration) {
	mem := make([]uint32, numFns)
	exec := make([]time.Duration, numFns)
	span := maxExec - minExec
	for i := uint32(0); i < numFns; i++ {
		mem[i] = dist.Sample(rng)
		if span == 0 {
			exec[i] = minExec
		} else {
			exec[i] = minExec + time.Duration(rng.Int64N(int64(span)+1))
		}
	}
	return mem, exec
}

// jitterDuration applies deterministic +-20% execution jitter while staying >= 1ns.
func jitterDuration(base time.Duration, rng *rand.Rand) time.Duration {
	factor := 0.8 + 0.4*rng.Float64()
	d := time.Duration(math.Round(float64(base) * factor))
	if d < 1 {
		return 1
	}
	return d
}

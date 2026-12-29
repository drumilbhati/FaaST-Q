// Command faastq-sim runs deterministic open-loop discrete-event simulations
// over real Azure Functions traces or synthetic stress workloads and exports
// unified JSON or CSV metric reports.
package main

import (
	"errors"
	"flag"
	"fmt"
	"io"
	"math"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"time"

	"faastq/pkg/scheduler"
	"faastq/pkg/sim"
)

// policyFactory constructs a scheduler.Scheduler for a given cluster size and seed.
type policyFactory func(workers uint32, seed uint64) scheduler.Scheduler

// policyRegistry maps CLI --policy names to scheduler constructors.
// Phase 2 (#5, #7) and Phase 3 (#11) policies register directly into this map.
var policyRegistry = map[string]policyFactory{
	"round-robin": func(workers uint32, _ uint64) scheduler.Scheduler {
		return &roundRobinScheduler{workers: workers}
	},
	"ch-bl": func(workers uint32, seed uint64) scheduler.Scheduler {
		return scheduler.NewCHBL(workers, seed)
	},
	"least-loaded": func(workers uint32, seed uint64) scheduler.Scheduler {
		return scheduler.NewLeastLoaded(workers, seed)
	},
	"greedy-packing": func(workers uint32, seed uint64) scheduler.Scheduler {
		return scheduler.NewGreedyPacking(workers, seed)
	},
	"hermod-hybrid": func(workers uint32, seed uint64) scheduler.Scheduler {
		return scheduler.NewHermodHybrid(workers, seed)
	},
	"vanilla-hiku": func(workers uint32, seed uint64) scheduler.Scheduler {
		return scheduler.NewVanillaHiku(workers, seed)
	},
}

// roundRobinScheduler is a minimal deterministic smoke-test policy bundled in
// Phase 1.4 prior to Issue #5 static baselines and Phase 2 FaaST-Q Player.
type roundRobinScheduler struct {
	workers uint32
	next    uint32
}

var _ scheduler.Scheduler = (*roundRobinScheduler)(nil)

func (r *roundRobinScheduler) OnArrival(_ scheduler.Request) scheduler.Decision {
	w := r.next
	r.next = (r.next + 1) % r.workers
	return scheduler.Decision{
		WorkerID: w,
		TTLScale: 1.0,
	}
}

func (r *roundRobinScheduler) OnWorkerOffer(_ scheduler.OfferEvent)  {}
func (r *roundRobinScheduler) OnWorkerEvict(_ scheduler.EvictEvent)  {}
func (r *roundRobinScheduler) OnWorkerStatus(_ scheduler.WorkerStatus) {}

// timingScheduler decorates a scheduler.Scheduler outside pkg/sim to measure
// wall-clock OnArrival latency without introducing time.Now() inside pkg/sim.
type timingScheduler struct {
	inner     scheduler.Scheduler
	collector *sim.MetricsCollector
}

var _ scheduler.Scheduler = (*timingScheduler)(nil)

func (t *timingScheduler) OnArrival(req scheduler.Request) scheduler.Decision {
	start := time.Now()
	dec := t.inner.OnArrival(req)
	t.collector.RecordDecisionLatency(time.Since(start).Nanoseconds())
	return dec
}

func (t *timingScheduler) OnWorkerOffer(ev scheduler.OfferEvent)   { t.inner.OnWorkerOffer(ev) }
func (t *timingScheduler) OnWorkerEvict(ev scheduler.EvictEvent)   { t.inner.OnWorkerEvict(ev) }
func (t *timingScheduler) OnWorkerStatus(st scheduler.WorkerStatus) { t.inner.OnWorkerStatus(st) }

func main() {
	if err := run(os.Args[1:], os.Stdout, os.Stderr); err != nil {
		fmt.Fprintf(os.Stderr, "faastq-sim: %v\n", err)
		os.Exit(1)
	}
}

func run(args []string, stdout, stderr io.Writer) error {
	fs := flag.NewFlagSet("faastq-sim", flag.ContinueOnError)
	fs.SetOutput(stderr)

	var (
		policy         string
		workers        uint
		ramMB          uint64
		cpus           uint
		oversub        float64
		baseTTL        time.Duration
		adaptiveTTL    bool
		evictPolicyStr string
		statusInterval time.Duration
		warmup         time.Duration
		seed           uint64
		memSeed        uint64

		tracePath      string
		memTracePath   string
		windowStartSec float64
		windowDurSec   float64
		maxRequests    int

		workload     string
		numFunctions uint
		numRequests  int
		rps          float64
		zipfS        float64

		burst         float64
		burstStart    time.Duration
		burstDuration time.Duration

		outPath string
		format  string
	)

	fs.StringVar(&policy, "policy", "round-robin", "Scheduling policy ("+availablePolicies()+")")
	fs.UintVar(&workers, "workers", 10, "Number of homogeneous workers in the cluster")
	fs.Uint64Var(&ramMB, "ram-mb", 0, "Fixed RAM cap per worker in MB (0 = auto-compute from --oversub or default 4096)")
	fs.UintVar(&cpus, "cpus", 4, "Execution slots (vCPUs) per worker")
	fs.Float64Var(&oversub, "oversub", 0, "Target RAM oversubscription ratio (e.g. 1.5, 2.0, 3.0); overrides default --ram-mb when --ram-mb=0")
	fs.DurationVar(&baseTTL, "base-ttl", 45*time.Second, "Default idle sandbox keep-alive TTL")
	fs.BoolVar(&adaptiveTTL, "adaptive-ttl", false, "Enable per-function adaptive IAT keep-alive TTL")
	fs.StringVar(&evictPolicyStr, "evict-policy", "lru", "Worker eviction policy under RAM pressure (lru|priority)")
	fs.DurationVar(&statusInterval, "status-interval", time.Second, "Periodic worker STATUS heartbeat interval (0 disables)")
	fs.DurationVar(&warmup, "warmup", 60*time.Second, "Warmup interval excluded from steady-state latency and cold-start metrics")
	fs.Uint64Var(&seed, "seed", 42, "Deterministic PRNG seed")
	fs.Uint64Var(&memSeed, "mem-seed", 0, "Deterministic seed for 2019 memory tier sampling (0 derives from --seed)")

	fs.StringVar(&tracePath, "trace", "", "Path to AzureFunctionsInvocationTrace2021 CSV/TXT file")
	fs.StringVar(&memTracePath, "mem-trace", "", "Path to AzureFunctionsDataset2019 app_memory_percentiles CSV file or directory")
	fs.Float64Var(&windowStartSec, "window-start", 0, "Azure trace slice start time in seconds")
	fs.Float64Var(&windowDurSec, "window-duration", 0, "Azure trace slice duration in seconds (0 = full trace)")
	fs.IntVar(&maxRequests, "max-requests", 0, "Maximum Azure trace rows to load before sorting (0 = unlimited)")

	fs.StringVar(&workload, "workload", "zipf", "Synthetic workload when --trace is empty (zipf|regime)")
	fs.UintVar(&numFunctions, "num-functions", 64, "Number of functions for synthetic workloads")
	fs.IntVar(&numRequests, "num-requests", 10000, "Number of invocations for zipf synthetic workload")
	fs.Float64Var(&rps, "rps", 100.0, "Mean open-loop arrival rate (req/s) for zipf synthetic workload")
	fs.Float64Var(&zipfS, "zipf-s", 1.2, "Zipf popularity exponent (> 1.0)")

	fs.Float64Var(&burst, "burst", 1.0, "Flash-crowd burst multiplier (>= 1.0) applied over [burst-start, burst-start+burst-duration]")
	fs.DurationVar(&burstStart, "burst-start", 60*time.Second, "Flash-crowd burst window start offset")
	fs.DurationVar(&burstDuration, "burst-duration", 30*time.Second, "Flash-crowd burst window duration")

	fs.StringVar(&outPath, "out", "", "Output file path for metrics report (empty writes to stdout)")
	fs.StringVar(&format, "format", "", "Output format: json or csv (defaults to extension of --out or json)")

	if err := fs.Parse(args); err != nil {
		if errors.Is(err, flag.ErrHelp) {
			return nil
		}
		return err
	}
	if workers == 0 || workers > math.MaxUint32 {
		return fmt.Errorf("--workers must be in [1, %d]", math.MaxUint32)
	}
	if cpus == 0 || cpus > math.MaxUint32 {
		return fmt.Errorf("--cpus must be in [1, %d]", math.MaxUint32)
	}
	if numFunctions > math.MaxUint32 {
		return fmt.Errorf("--num-functions must be <= %d", math.MaxUint32)
	}

	factory, ok := policyRegistry[policy]
	if !ok {
		return fmt.Errorf("unknown --policy %q (available: %s)", policy, availablePolicies())
	}

	var evictPolicy sim.EvictPolicy
	switch strings.ToLower(strings.TrimSpace(evictPolicyStr)) {
	case "lru":
		evictPolicy = sim.EvictLRU
	case "priority":
		evictPolicy = sim.EvictPriority
	default:
		return fmt.Errorf("invalid --evict-policy %q (expected lru or priority)", evictPolicyStr)
	}

	outFormat := strings.ToLower(strings.TrimSpace(format))
	if outFormat == "" {
		if strings.EqualFold(filepath.Ext(outPath), ".csv") {
			outFormat = "csv"
		} else {
			outFormat = "json"
		}
	}
	if outFormat != "json" && outFormat != "csv" {
		return fmt.Errorf("invalid --format %q (expected json or csv)", outFormat)
	}

	var memDist *sim.MemoryDist
	var err error
	if memTracePath != "" {
		memDist, err = sim.LoadAzure2019MemoryDist(memTracePath)
		if err != nil {
			return err
		}
	} else {
		memDist = sim.DefaultAzure2019MemoryDist()
	}

	if memSeed == 0 {
		memSeed = seed ^ 0xa5a5a5a5a5a5a5a5
	}

	var tr *sim.Trace
	workloadLabel := workload
	if tracePath != "" {
		workloadLabel = "azure2021:" + filepath.Base(tracePath)
		tr, err = sim.LoadAzure2021(tracePath, memDist, sim.AzureTraceOptions{
			WindowStartSec:    windowStartSec,
			WindowDurationSec: windowDurSec,
			MaxRequests:       maxRequests,
			MemSeed:           memSeed,
		})
		if err != nil {
			return err
		}
	} else {
		switch strings.ToLower(strings.TrimSpace(workload)) {
		case "zipf":
			tr, err = sim.GenerateZipfTrace(sim.ZipfConfig{
				NumFunctions:   uint32(numFunctions),
				NumRequests:    numRequests,
				ArrivalRateRPS: rps,
				ZipfS:          zipfS,
				MemoryDist:     memDist,
				Seed:           seed,
				MemSeed:        memSeed,
			})
		case "regime":
			tr, err = sim.GenerateRegimeTrace(sim.RegimeConfig{
				NumFunctions: uint32(numFunctions),
				ZipfS:        zipfS,
				MemoryDist:   memDist,
				Seed:         seed,
				MemSeed:      memSeed,
			})
		default:
			return fmt.Errorf("invalid --workload %q (expected zipf or regime, or pass --trace)", workload)
		}
		if err != nil {
			return err
		}
	}

	if math.IsNaN(burst) || math.IsInf(burst, 0) || burst < 1.0 {
		return errors.New("--burst must be finite and >= 1.0")
	}
	if burst > 1.0 {
		if err := sim.InjectFlashBurst(tr, int64(burstStart), int64(burstDuration), burst); err != nil {
			return err
		}
	}

	workerRAM := ramMB
	if workerRAM == 0 {
		if oversub > 0 {
			workerRAM, err = sim.ComputeWorkerRAMMB(tr.WorkingSetMB, uint32(workers), oversub)
			if err != nil {
				return err
			}
		} else {
			workerRAM = 4096
		}
	}
	var effectiveOversub float64
	if tr.WorkingSetMB > 0 && workerRAM > 0 {
		effectiveOversub = float64(tr.WorkingSetMB) / float64(uint64(workers)*workerRAM)
	}

	collector := sim.NewMetricsCollector(warmup)
	sched := &timingScheduler{
		inner:     factory(uint32(workers), seed),
		collector: collector,
	}

	eng, err := sim.NewEngine(sim.Config{
		Workers:        uint32(workers),
		WorkerRAMMB:    workerRAM,
		WorkerCPUs:     uint32(cpus),
		BaseTTL:        baseTTL,
		AdaptiveTTL:    adaptiveTTL,
		EvictPolicy:    evictPolicy,
		StatusInterval: statusInterval,
		Seed:           seed,
		OnOutcome:      collector.RecordOutcome,
	}, sched)
	if err != nil {
		return err
	}

	tr.ScheduleAll(eng)
	summary := eng.Run()

	report := collector.Finalize(sim.RunMetadata{
		Policy:           policy,
		Workload:         workloadLabel,
		Seed:             seed,
		Workers:          uint32(workers),
		WorkerRAMMB:      workerRAM,
		WorkerCPUs:       uint32(cpus),
		OversubRatio:     effectiveOversub,
		BurstMultiplier:  burst,
		WorkingSetMB:     tr.WorkingSetMB,
		UniqueFunctions:  tr.UniqueFunctions,
		DroppedTraceRows: tr.DroppedRows,
	}, summary)

	var outWriter io.Writer = stdout
	if outPath != "" {
		if dir := filepath.Dir(outPath); dir != "." && dir != "" {
			if err := os.MkdirAll(dir, 0o755); err != nil {
				return fmt.Errorf("create output directory %q: %w", dir, err)
			}
		}
		f, err := os.Create(outPath)
		if err != nil {
			return fmt.Errorf("create output file %q: %w", outPath, err)
		}
		defer f.Close()
		outWriter = f
	}

	switch outFormat {
	case "json":
		return report.WriteJSON(outWriter)
	case "csv":
		return report.WriteCSV(outWriter, true)
	default:
		return fmt.Errorf("unsupported format %q", outFormat)
	}
}

func availablePolicies() string {
	names := make([]string, 0, len(policyRegistry))
	for k := range policyRegistry {
		names = append(names, k)
	}
	sort.Strings(names)
	return strings.Join(names, ", ")
}

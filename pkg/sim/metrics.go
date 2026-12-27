package sim

import (
	"encoding/csv"
	"encoding/json"
	"fmt"
	"io"
	"math"
	"sort"
	"strconv"
	"time"
)

// CoachSlowdownCap is the fixed slowdown normalization cap S_max = 10.0 from
// docs/EVALUATION_METHODOLOGY.md §4.6.
const CoachSlowdownCap = 10.0

// RunMetadata describes the experimental configuration recorded alongside a
// Report in both JSON and CSV outputs (shared by faastq-sim and Phase 4 loadgen).
type RunMetadata struct {
	Policy           string  `json:"policy"`
	Workload         string  `json:"workload"`
	Seed             uint64  `json:"seed"`
	Workers          uint32  `json:"workers"`
	WorkerRAMMB      uint64  `json:"worker_ram_mb"`
	WorkerCPUs       uint32  `json:"worker_cpus"`
	OversubRatio     float64 `json:"oversub_ratio"`
	BurstMultiplier  float64 `json:"burst_multiplier"`
	WarmupSec        float64 `json:"warmup_sec"`
	WorkingSetMB     uint64  `json:"working_set_mb"`
	UniqueFunctions  uint32  `json:"unique_functions"`
	DroppedTraceRows uint64  `json:"dropped_trace_rows"`
}

// Report captures the complete, unified benchmark metric set specified in
// docs/EVALUATION_METHODOLOGY.md §4.
type Report struct {
	Meta RunMetadata `json:"meta"`

	// Full-run counters.
	TotalArrivals   uint64 `json:"total_arrivals"`
	Dispatched      uint64 `json:"dispatched"`
	Completed       uint64 `json:"completed"`
	WarmHits        uint64 `json:"warm_hits"`
	ColdStarts      uint64 `json:"cold_starts"`
	Rejected        uint64 `json:"rejected"`
	OOMs            uint64 `json:"ooms"`
	ForcedEvictions uint64 `json:"forced_evictions"`
	TTLExpirations  uint64 `json:"ttl_expirations"`

	// Post-warmup steady-state counters.
	SteadyArrivals   uint64 `json:"steady_arrivals"`
	SteadyDispatched uint64 `json:"steady_dispatched"`
	SteadyCompleted  uint64 `json:"steady_completed"`
	SteadyWarmHits   uint64 `json:"steady_warm_hits"`
	SteadyColdStarts uint64 `json:"steady_cold_starts"`
	SteadyRejected   uint64 `json:"steady_rejected"`
	SteadyOOMs       uint64 `json:"steady_ooms"`

	// End-to-end latency (ms) and slowdown over steady-state completed requests.
	LatencyP50Ms  float64 `json:"latency_p50_ms"`
	LatencyP99Ms  float64 `json:"latency_p99_ms"`
	LatencyP999Ms float64 `json:"latency_p999_ms"`
	LatencyMeanMs float64 `json:"latency_mean_ms"`
	SlowdownP50   float64 `json:"slowdown_p50"`
	SlowdownP99   float64 `json:"slowdown_p99"`
	SlowdownP999  float64 `json:"slowdown_p999"`

	// Cold starts, memory safety, and evictions.
	ColdStartRatePct    float64 `json:"cold_start_rate_pct"`
	OOMRate             float64 `json:"oom_rate"`
	AdmissionRejectRate float64 `json:"admission_reject_rate"`
	GuardrailOrOOMRate  float64 `json:"guardrail_or_oom_rate"`
	ForcedEvictionRate  float64 `json:"forced_eviction_rate"`

	// Memory efficiency and load balance.
	WastedMemMBSec float64 `json:"wasted_mem_mb_sec"`
	BusyMemMBSec   float64 `json:"busy_mem_mb_sec"`
	EMCR           float64 `json:"emcr"`
	RAMUtilCV      float64 `json:"ram_util_cv"`
	ReqCountCV     float64 `json:"req_count_cv"`

	// Control-plane decision latency quantiles (ns).
	DecisionLatencySamples uint64 `json:"decision_latency_samples"`
	DecisionP50Ns          int64  `json:"decision_p50_ns"`
	DecisionP99Ns          int64  `json:"decision_p99_ns"`
	DecisionP999Ns         int64  `json:"decision_p999_ns"`

	// Reference Coach composite reward in [-1, 0] (§4.6).
	CoachReward float64 `json:"coach_reward"`

	// Simulation horizon metadata.
	SimDurationSec  float64 `json:"sim_duration_sec"`
	EventsProcessed uint64  `json:"events_processed"`
}

// MetricsCollector aggregates streaming RequestOutcome and decision-latency
// samples purely deterministically (zero wall-clock calls inside pkg/sim).
type MetricsCollector struct {
	warmupNs int64

	steadyArrivals   uint64
	steadyDispatched uint64
	steadyCompleted  uint64
	steadyWarmHits   uint64
	steadyColdStarts uint64
	steadyRejected   uint64
	steadyOOMs       uint64

	latenciesMs []float64
	slowdowns   []float64
	decisionNs  []int64
}

// NewMetricsCollector constructs a collector that excludes arrivals with
// ArrivalNs < warmup from steady-state latency and cold-start quantiles while
// preserving full-run safety counts in Report.
func NewMetricsCollector(warmup time.Duration) *MetricsCollector {
	wNs := int64(warmup)
	if wNs < 0 {
		wNs = 0
	}
	return &MetricsCollector{warmupNs: wNs}
}

// RecordOutcome ingests one completed, rejected, or OOM RequestOutcome from Engine.
func (m *MetricsCollector) RecordOutcome(out RequestOutcome) {
	if out.ArrivalNs < m.warmupNs {
		return
	}
	m.steadyArrivals++
	if out.Rejected {
		m.steadyRejected++
		return
	}
	m.steadyDispatched++
	if out.OOM {
		m.steadyOOMs++
		return
	}
	m.steadyCompleted++
	if out.ActualWarm {
		m.steadyWarmHits++
	} else {
		m.steadyColdStarts++
	}

	latNs := out.CompletionNs - out.ArrivalNs
	if latNs < 0 {
		latNs = 0
	}
	m.latenciesMs = append(m.latenciesMs, float64(latNs)/1e6)

	slowdown := 1.0
	if out.ExecDuration > 0 {
		slowdown = float64(latNs) / float64(out.ExecDuration)
		if slowdown < 1.0 {
			slowdown = 1.0
		}
	}
	m.slowdowns = append(m.slowdowns, slowdown)
}

// RecordDecisionLatency records one scheduler OnArrival wall-clock duration in
// nanoseconds (measured by an external decorator outside pkg/sim).
func (m *MetricsCollector) RecordDecisionLatency(ns int64) {
	if ns < 0 {
		ns = 0
	}
	m.decisionNs = append(m.decisionNs, ns)
}

// Finalize combines collected streaming samples with Engine's RunSummary into a
// deterministic Report matching docs/EVALUATION_METHODOLOGY.md §4.
func (m *MetricsCollector) Finalize(meta RunMetadata, summary RunSummary) Report {
	meta.WarmupSec = float64(m.warmupNs) / 1e9

	rep := Report{
		Meta:            meta,
		TotalArrivals:   summary.TotalArrivals,
		Dispatched:      summary.Dispatched,
		Completed:       summary.Completed,
		WarmHits:        summary.WarmHits,
		ColdStarts:      summary.ColdStarts,
		Rejected:        summary.Rejected,
		OOMs:            summary.OOMs,
		ForcedEvictions: summary.ForcedEvictions,
		TTLExpirations:  summary.TTLExpirations,

		SteadyArrivals:   m.steadyArrivals,
		SteadyDispatched: m.steadyDispatched,
		SteadyCompleted:  m.steadyCompleted,
		SteadyWarmHits:   m.steadyWarmHits,
		SteadyColdStarts: m.steadyColdStarts,
		SteadyRejected:   m.steadyRejected,
		SteadyOOMs:       m.steadyOOMs,

		WastedMemMBSec:  summary.WastedMemMBSec,
		BusyMemMBSec:    summary.BusyMemMBSec,
		EMCR:            summary.EMCR,
		SimDurationSec:  float64(summary.SimEndNs-summary.SimStartNs) / 1e9,
		EventsProcessed: summary.EventsProcessed,
	}

	if len(m.latenciesMs) > 0 {
		lats := make([]float64, len(m.latenciesMs))
		copy(lats, m.latenciesMs)
		sort.Float64s(lats)
		rep.LatencyP50Ms = quantileFloat64(lats, 0.50)
		rep.LatencyP99Ms = quantileFloat64(lats, 0.99)
		rep.LatencyP999Ms = quantileFloat64(lats, 0.999)
		var sum float64
		for _, v := range lats {
			sum += v
		}
		rep.LatencyMeanMs = sum / float64(len(lats))
	}

	if len(m.slowdowns) > 0 {
		sds := make([]float64, len(m.slowdowns))
		copy(sds, m.slowdowns)
		sort.Float64s(sds)
		rep.SlowdownP50 = quantileFloat64(sds, 0.50)
		rep.SlowdownP99 = quantileFloat64(sds, 0.99)
		rep.SlowdownP999 = quantileFloat64(sds, 0.999)
	}

	if m.steadyDispatched > 0 {
		rep.ColdStartRatePct = 100.0 * float64(m.steadyColdStarts) / float64(m.steadyDispatched)
	} else if summary.Dispatched > 0 && m.warmupNs == 0 {
		rep.ColdStartRatePct = 100.0 * float64(summary.ColdStarts) / float64(summary.Dispatched)
	}

	if summary.TotalArrivals > 0 {
		rep.OOMRate = float64(summary.OOMs) / float64(summary.TotalArrivals)
		rep.AdmissionRejectRate = float64(summary.Rejected) / float64(summary.TotalArrivals)
		rep.GuardrailOrOOMRate = float64(summary.OOMs+summary.Rejected) / float64(summary.TotalArrivals)
	}
	if summary.ColdStarts > 0 {
		rep.ForcedEvictionRate = float64(summary.ForcedEvictions) / float64(summary.ColdStarts)
	}

	if len(summary.WorkerSummaries) > 0 {
		ramUtils := make([]float64, len(summary.WorkerSummaries))
		reqCounts := make([]float64, len(summary.WorkerSummaries))
		for i, ws := range summary.WorkerSummaries {
			ramUtils[i] = ws.AvgRAMUtilization
			reqCounts[i] = float64(ws.RequestsAssigned)
		}
		rep.RAMUtilCV = coefficientOfVariation(ramUtils)
		rep.ReqCountCV = coefficientOfVariation(reqCounts)
	}

	if len(m.decisionNs) > 0 {
		durs := make([]int64, len(m.decisionNs))
		copy(durs, m.decisionNs)
		sort.Slice(durs, func(i, j int) bool { return durs[i] < durs[j] })
		rep.DecisionLatencySamples = uint64(len(durs))
		rep.DecisionP50Ns = quantileInt64(durs, 0.50)
		rep.DecisionP99Ns = quantileInt64(durs, 0.99)
		rep.DecisionP999Ns = quantileInt64(durs, 0.999)
	}

	// Composite Coach reward (§4.6):
	// r = -(0.5 * min(1, (p99Slowdown - 1)/S_max) + 0.3 * coldStartFrac + 0.2 * guardrailOrOOMRate)
	p99SD := rep.SlowdownP99
	if p99SD < 1.0 {
		p99SD = 1.0
	}
	normSlowdown := math.Min(1.0, (p99SD-1.0)/CoachSlowdownCap)
	coldFrac := rep.ColdStartRatePct / 100.0
	steadySafetyRate := rep.GuardrailOrOOMRate
	if m.steadyArrivals > 0 {
		steadySafetyRate = float64(m.steadyOOMs+m.steadyRejected) / float64(m.steadyArrivals)
	}
	rep.CoachReward = -(0.5*normSlowdown + 0.3*coldFrac + 0.2*steadySafetyRate)

	return rep
}

// WriteJSON serializes the Report as pretty-printed JSON.
func (r Report) WriteJSON(w io.Writer) error {
	enc := json.NewEncoder(w)
	enc.SetIndent("", "  ")
	if err := enc.Encode(r); err != nil {
		return fmt.Errorf("sim: encode report JSON: %w", err)
	}
	return nil
}

// CSVHeaders returns the canonical ordered column list for Report CSV export.
func CSVHeaders() []string {
	return []string{
		"policy", "workload", "seed", "workers", "worker_ram_mb", "worker_cpus",
		"oversub_ratio", "burst_multiplier", "warmup_sec", "working_set_mb",
		"unique_functions", "dropped_trace_rows",
		"total_arrivals", "dispatched", "completed", "warm_hits", "cold_starts",
		"rejected", "ooms", "forced_evictions", "ttl_expirations",
		"steady_arrivals", "steady_dispatched", "steady_completed",
		"steady_warm_hits", "steady_cold_starts", "steady_rejected", "steady_ooms",
		"latency_p50_ms", "latency_p99_ms", "latency_p999_ms", "latency_mean_ms",
		"slowdown_p50", "slowdown_p99", "slowdown_p999",
		"cold_start_rate_pct", "oom_rate", "admission_reject_rate",
		"guardrail_or_oom_rate", "forced_eviction_rate",
		"wasted_mem_mb_sec", "busy_mem_mb_sec", "emcr",
		"ram_util_cv", "req_count_cv",
		"decision_latency_samples", "decision_p50_ns", "decision_p99_ns", "decision_p999_ns",
		"coach_reward", "sim_duration_sec", "events_processed",
	}
}

// WriteCSV writes the Report as one CSV record (optionally preceded by CSVHeaders).
func (r Report) WriteCSV(w io.Writer, includeHeader bool) error {
	cw := csv.NewWriter(w)
	if includeHeader {
		if err := cw.Write(CSVHeaders()); err != nil {
			return fmt.Errorf("sim: write report CSV header: %w", err)
		}
	}
	row := []string{
		r.Meta.Policy,
		r.Meta.Workload,
		strconv.FormatUint(r.Meta.Seed, 10),
		strconv.FormatUint(uint64(r.Meta.Workers), 10),
		strconv.FormatUint(r.Meta.WorkerRAMMB, 10),
		strconv.FormatUint(uint64(r.Meta.WorkerCPUs), 10),
		formatFloat(r.Meta.OversubRatio),
		formatFloat(r.Meta.BurstMultiplier),
		formatFloat(r.Meta.WarmupSec),
		strconv.FormatUint(r.Meta.WorkingSetMB, 10),
		strconv.FormatUint(uint64(r.Meta.UniqueFunctions), 10),
		strconv.FormatUint(r.Meta.DroppedTraceRows, 10),
		strconv.FormatUint(r.TotalArrivals, 10),
		strconv.FormatUint(r.Dispatched, 10),
		strconv.FormatUint(r.Completed, 10),
		strconv.FormatUint(r.WarmHits, 10),
		strconv.FormatUint(r.ColdStarts, 10),
		strconv.FormatUint(r.Rejected, 10),
		strconv.FormatUint(r.OOMs, 10),
		strconv.FormatUint(r.ForcedEvictions, 10),
		strconv.FormatUint(r.TTLExpirations, 10),
		strconv.FormatUint(r.SteadyArrivals, 10),
		strconv.FormatUint(r.SteadyDispatched, 10),
		strconv.FormatUint(r.SteadyCompleted, 10),
		strconv.FormatUint(r.SteadyWarmHits, 10),
		strconv.FormatUint(r.SteadyColdStarts, 10),
		strconv.FormatUint(r.SteadyRejected, 10),
		strconv.FormatUint(r.SteadyOOMs, 10),
		formatFloat(r.LatencyP50Ms),
		formatFloat(r.LatencyP99Ms),
		formatFloat(r.LatencyP999Ms),
		formatFloat(r.LatencyMeanMs),
		formatFloat(r.SlowdownP50),
		formatFloat(r.SlowdownP99),
		formatFloat(r.SlowdownP999),
		formatFloat(r.ColdStartRatePct),
		formatFloat(r.OOMRate),
		formatFloat(r.AdmissionRejectRate),
		formatFloat(r.GuardrailOrOOMRate),
		formatFloat(r.ForcedEvictionRate),
		formatFloat(r.WastedMemMBSec),
		formatFloat(r.BusyMemMBSec),
		formatFloat(r.EMCR),
		formatFloat(r.RAMUtilCV),
		formatFloat(r.ReqCountCV),
		strconv.FormatUint(r.DecisionLatencySamples, 10),
		strconv.FormatInt(r.DecisionP50Ns, 10),
		strconv.FormatInt(r.DecisionP99Ns, 10),
		strconv.FormatInt(r.DecisionP999Ns, 10),
		formatFloat(r.CoachReward),
		formatFloat(r.SimDurationSec),
		strconv.FormatUint(r.EventsProcessed, 10),
	}
	if err := cw.Write(row); err != nil {
		return fmt.Errorf("sim: write report CSV row: %w", err)
	}
	cw.Flush()
	if err := cw.Error(); err != nil {
		return fmt.Errorf("sim: flush report CSV: %w", err)
	}
	return nil
}

func formatFloat(v float64) string {
	return strconv.FormatFloat(v, 'f', 6, 64)
}

// quantileFloat64 computes the exact nearest-rank p-th quantile on a sorted
// non-empty slice (p in [0, 1]).
func quantileFloat64(sorted []float64, p float64) float64 {
	n := len(sorted)
	if n == 0 {
		return 0
	}
	idx := int(math.Ceil(p*float64(n))) - 1
	if idx < 0 {
		idx = 0
	}
	if idx >= n {
		idx = n - 1
	}
	return sorted[idx]
}

func quantileInt64(sorted []int64, p float64) int64 {
	n := len(sorted)
	if n == 0 {
		return 0
	}
	idx := int(math.Ceil(p*float64(n))) - 1
	if idx < 0 {
		idx = 0
	}
	if idx >= n {
		idx = n - 1
	}
	return sorted[idx]
}

// coefficientOfVariation computes population CV = sigma / mu (0 when mu == 0),
// matching docs/EVALUATION_METHODOLOGY.md §4.4.
func coefficientOfVariation(xs []float64) float64 {
	if len(xs) == 0 {
		return 0
	}
	var sum float64
	for _, x := range xs {
		sum += x
	}
	mean := sum / float64(len(xs))
	if mean <= 0 {
		return 0
	}
	var sqDiff float64
	for _, x := range xs {
		d := x - mean
		sqDiff += d * d
	}
	stddev := math.Sqrt(sqDiff / float64(len(xs)))
	return stddev / mean
}

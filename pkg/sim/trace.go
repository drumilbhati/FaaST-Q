package sim

import (
	"encoding/csv"
	"errors"
	"fmt"
	"io"
	"math"
	"math/rand/v2"
	"os"
	"path/filepath"
	"sort"
	"strconv"
	"strings"
	"time"

	"faastq/pkg/scheduler"
)

// MemoryTiers defines the 5 discrete heterogeneous sandbox memory tiers (MB)
// calibrated from AzureFunctionsDataset2019 per docs/EVALUATION_METHODOLOGY.md §3.2.
var MemoryTiers = [5]uint32{128, 256, 512, 1024, 2048}

// SnapMemoryTier clamps a raw memory value (MB) to [128, 2048] and snaps it to
// the nearest tier in MemoryTiers, breaking exact midpoints upward to the
// conservative larger tier.
func SnapMemoryTier(mb float64) uint32 {
	if math.IsNaN(mb) || math.IsInf(mb, -1) || mb <= float64(MemoryTiers[0]) {
		return MemoryTiers[0]
	}
	if math.IsInf(mb, 1) || mb >= float64(MemoryTiers[len(MemoryTiers)-1]) {
		return MemoryTiers[len(MemoryTiers)-1]
	}
	for i := 0; i < len(MemoryTiers)-1; i++ {
		lo := float64(MemoryTiers[i])
		hi := float64(MemoryTiers[i+1])
		if mb <= hi {
			mid := (lo + hi) / 2.0
			if mb < mid {
				return MemoryTiers[i]
			}
			return MemoryTiers[i+1]
		}
	}
	return MemoryTiers[len(MemoryTiers)-1]
}

// MemoryDist represents an empirical discrete distribution over MemoryTiers.
type MemoryDist struct {
	weights [5]uint64
	total   uint64
}

// DefaultAzure2019MemoryDist returns a deterministic fallback distribution
// matching the skewed AzureFunctionsDataset2019 AverageAllocatedMb tiers when
// local 2019 CSV files are not supplied.
func DefaultAzure2019MemoryDist() *MemoryDist {
	d := &MemoryDist{
		// Empirical weights across {128, 256, 512, 1024, 2048} MB.
		weights: [5]uint64{45, 28, 15, 8, 4},
	}
	for _, w := range d.weights {
		d.total += w
	}
	return d
}

// AddSample snaps mb to the nearest MemoryTier and increments its weight.
func (d *MemoryDist) AddSample(mb float64) {
	tier := SnapMemoryTier(mb)
	for i, t := range MemoryTiers {
		if t == tier {
			d.weights[i]++
			d.total++
			return
		}
	}
}

// TotalSamples returns the total number of samples aggregated in this distribution.
func (d *MemoryDist) TotalSamples() uint64 {
	return d.total
}

// TierWeights returns a copy of the sample counts per tier in MemoryTiers order.
func (d *MemoryDist) TierWeights() [5]uint64 {
	return d.weights
}

// Sample draws one memory tier (MB) deterministically from rng.
func (d *MemoryDist) Sample(rng *rand.Rand) uint32 {
	if d == nil || d.total == 0 {
		return DefaultAzure2019MemoryDist().Sample(rng)
	}
	pick := rng.Uint64N(d.total)
	var acc uint64
	for i, w := range d.weights {
		acc += w
		if pick < acc {
			return MemoryTiers[i]
		}
	}
	return MemoryTiers[len(MemoryTiers)-1]
}

// ParseAzure2019MemoryDist parses an AzureFunctionsDataset2019
// app_memory_percentiles.anon.d*.csv stream into a MemoryDist.
func ParseAzure2019MemoryDist(r io.Reader) (*MemoryDist, error) {
	dist := &MemoryDist{}
	if err := parseAzure2019Into(r, dist); err != nil {
		return nil, err
	}
	if dist.total == 0 {
		return nil, errors.New("sim: no valid AverageAllocatedMb rows parsed from Azure 2019 memory stream")
	}
	return dist, nil
}

func parseAzure2019Into(r io.Reader, dist *MemoryDist) error {
	cr := csv.NewReader(r)
	cr.ReuseRecord = true
	cr.FieldsPerRecord = -1

	header, err := cr.Read()
	if err != nil {
		return fmt.Errorf("sim: read Azure 2019 memory header: %w", err)
	}

	avgCol := -1
	for i, col := range header {
		if strings.EqualFold(strings.TrimSpace(col), "AverageAllocatedMb") {
			avgCol = i
			break
		}
	}
	if avgCol < 0 {
		return errors.New("sim: Azure 2019 memory CSV missing AverageAllocatedMb column")
	}

	for {
		rec, err := cr.Read()
		if err == io.EOF {
			break
		}
		if err != nil {
			var parseErr *csv.ParseError
			if errors.As(err, &parseErr) {
				continue
			}
			return fmt.Errorf("sim: read Azure 2019 memory CSV: %w", err)
		}
		if avgCol >= len(rec) {
			continue
		}
		val, err := strconv.ParseFloat(strings.TrimSpace(rec[avgCol]), 64)
		if err != nil || math.IsNaN(val) || math.IsInf(val, 0) || val <= 0 {
			continue
		}
		dist.AddSample(val)
	}
	return nil
}

// LoadAzure2019MemoryDist loads an Azure 2019 memory distribution from either a
// single CSV file or a directory containing app_memory_percentiles.anon.d*.csv files.
func LoadAzure2019MemoryDist(path string) (*MemoryDist, error) {
	info, err := os.Stat(path)
	if err != nil {
		return nil, fmt.Errorf("sim: stat Azure 2019 memory path %q: %w", path, err)
	}

	var files []string
	if info.IsDir() {
		matches, err := filepath.Glob(filepath.Join(path, "app_memory_percentiles.anon.d*.csv"))
		if err != nil {
			return nil, fmt.Errorf("sim: glob Azure 2019 memory files in %q: %w", path, err)
		}
		if len(matches) == 0 {
			return nil, fmt.Errorf("sim: no app_memory_percentiles.anon.d*.csv files found in %q", path)
		}
		sort.Strings(matches)
		files = matches
	} else {
		files = []string{path}
	}

	dist := &MemoryDist{}
	for _, fpath := range files {
		f, err := os.Open(fpath)
		if err != nil {
			return nil, fmt.Errorf("sim: open %q: %w", fpath, err)
		}
		parseErr := parseAzure2019Into(f, dist)
		closeErr := f.Close()
		if parseErr != nil {
			return nil, fmt.Errorf("sim: parse %q: %w", fpath, parseErr)
		}
		if closeErr != nil {
			return nil, fmt.Errorf("sim: close %q: %w", fpath, closeErr)
		}
	}
	if dist.total == 0 {
		return nil, fmt.Errorf("sim: no valid memory rows found under %q", path)
	}
	return dist, nil
}

// AzureTraceOptions controls deterministic windowing and memory tier sampling
// when loading AzureFunctionsInvocationTrace2021.
type AzureTraceOptions struct {
	WindowStartSec    float64 // Inclusive lower bound on raw arrival_time = end_timestamp - duration (seconds).
	WindowDurationSec float64 // Optional window length in seconds (0 means unbounded).
	MaxRequests       int     // Optional cap on accepted rows before sorting (0 means unlimited).
	MemSeed           uint64  // Deterministic seed for sampling 2019 memory tiers per unique (app, func).
}

// Trace holds a normalized, open-loop, arrival-sorted workload ready to feed
// into Engine.ScheduleArrival or a live open-loop load generator.
type Trace struct {
	Requests        []scheduler.Request
	FnMemoryMB      map[uint32]uint32
	WorkingSetMB    uint64
	UniqueFunctions uint32
	DroppedRows     uint64
}

// ScheduleAll enqueues every request in tr onto eng in open-loop arrival order.
func (tr *Trace) ScheduleAll(eng *Engine) {
	for _, req := range tr.Requests {
		eng.ScheduleArrival(req)
	}
}

type rawAzureRow struct {
	arrNs   int64
	durNs   int64
	origIdx uint64
	fnKey   string
}

// ParseAzure2021 streams an AzureFunctionsInvocationTrace2021 CSV
// (app,func,end_timestamp,duration), reconstructs strict open-loop arrivals via
// t_arr = end_timestamp - duration, drops corrupt/negative rows, shifts
// timestamps so the first arrival begins at virtual time 0, sorts stably by
// (ArrivalNs, origIdx), and maps each unique (app, func) deterministically to a
// heterogeneous memory tier sampled from dist.
func ParseAzure2021(r io.Reader, dist *MemoryDist, opts AzureTraceOptions) (*Trace, error) {
	if opts.WindowStartSec < 0 {
		return nil, errors.New("sim: AzureTraceOptions.WindowStartSec must be >= 0")
	}
	if opts.WindowDurationSec < 0 {
		return nil, errors.New("sim: AzureTraceOptions.WindowDurationSec must be >= 0")
	}
	if opts.MaxRequests < 0 {
		return nil, errors.New("sim: AzureTraceOptions.MaxRequests must be >= 0")
	}
	if dist == nil {
		dist = DefaultAzure2019MemoryDist()
	}

	cr := csv.NewReader(r)
	cr.ReuseRecord = true
	cr.FieldsPerRecord = -1

	header, err := cr.Read()
	if err != nil {
		return nil, fmt.Errorf("sim: read Azure 2021 header: %w", err)
	}

	colApp, colFunc, colEnd, colDur := -1, -1, -1, -1
	for i, col := range header {
		switch strings.ToLower(strings.TrimSpace(col)) {
		case "app":
			colApp = i
		case "func":
			colFunc = i
		case "end_timestamp":
			colEnd = i
		case "duration":
			colDur = i
		}
	}
	if colApp < 0 || colFunc < 0 || colEnd < 0 || colDur < 0 {
		return nil, errors.New("sim: Azure 2021 CSV must include app, func, end_timestamp, duration columns")
	}

	maxCol := max(colApp, max(colFunc, max(colEnd, colDur)))
	hasWindowEnd := opts.WindowDurationSec > 0
	windowEndSec := opts.WindowStartSec + opts.WindowDurationSec

	var rows []rawAzureRow
	var dropped uint64
	var origIdx uint64

	// Intern (app, func) keys during streaming to avoid allocating duplicate
	// 130-byte strings across millions of invocations of the same function.
	keyIntern := make(map[string]string, 1024)

	for {
		rec, err := cr.Read()
		if err == io.EOF {
			break
		}
		if err != nil {
			var parseErr *csv.ParseError
			if errors.As(err, &parseErr) {
				dropped++
				continue
			}
			return nil, fmt.Errorf("sim: read Azure 2021 trace CSV: %w", err)
		}
		if maxCol >= len(rec) {
			dropped++
			continue
		}

		appID := strings.TrimSpace(rec[colApp])
		funcID := strings.TrimSpace(rec[colFunc])
		if appID == "" || funcID == "" {
			dropped++
			continue
		}

		endSec, err1 := strconv.ParseFloat(strings.TrimSpace(rec[colEnd]), 64)
		durSec, err2 := strconv.ParseFloat(strings.TrimSpace(rec[colDur]), 64)
		if err1 != nil || err2 != nil ||
			math.IsNaN(endSec) || math.IsInf(endSec, 0) ||
			math.IsNaN(durSec) || math.IsInf(durSec, 0) ||
			durSec <= 0 || endSec < 0 {
			dropped++
			continue
		}

		arrSec := endSec - durSec
		if arrSec < 0 {
			dropped++
			continue
		}

		if arrSec < opts.WindowStartSec {
			continue
		}
		if hasWindowEnd && arrSec >= windowEndSec {
			continue
		}

		arrScaled := math.Round(arrSec * 1e9)
		durScaled := math.Round(durSec * 1e9)
		if math.IsNaN(arrScaled) || math.IsInf(arrScaled, 0) || arrScaled < 0 || arrScaled >= float64(math.MaxInt64) ||
			math.IsNaN(durScaled) || math.IsInf(durScaled, 0) || durScaled < 0 || durScaled >= float64(math.MaxInt64) {
			dropped++
			continue
		}

		arrNs := int64(arrScaled)
		durNs := int64(durScaled)
		if durNs < 1 {
			durNs = 1
		}

		rawKey := appID + "\x00" + funcID
		key, ok := keyIntern[rawKey]
		if !ok {
			keyIntern[rawKey] = rawKey
			key = rawKey
		}

		rows = append(rows, rawAzureRow{
			arrNs:   arrNs,
			durNs:   durNs,
			origIdx: origIdx,
			fnKey:   key,
		})
		origIdx++

		if opts.MaxRequests > 0 && len(rows) >= opts.MaxRequests {
			break
		}
	}

	if len(rows) == 0 {
		return nil, fmt.Errorf("sim: no valid invocations parsed from Azure 2021 trace (dropped=%d)", dropped)
	}

	// Stable chronological sort by (arrNs, origIdx) per EVALUATION_METHODOLOGY.md §3.2.
	sort.Slice(rows, func(i, j int) bool {
		if rows[i].arrNs != rows[j].arrNs {
			return rows[i].arrNs < rows[j].arrNs
		}
		return rows[i].origIdx < rows[j].origIdx
	})

	t0 := rows[0].arrNs
	memRNG := newSeededRNG(opts.MemSeed)

	fnIDMap := make(map[string]uint32, len(keyIntern))
	fnMemMB := make(map[uint32]uint32, len(keyIntern))
	reqs := make([]scheduler.Request, len(rows))
	var workingSetMB uint64

	for i, row := range rows {
		fnID, ok := fnIDMap[row.fnKey]
		if !ok {
			fnID = uint32(len(fnIDMap))
			fnIDMap[row.fnKey] = fnID
			mem := dist.Sample(memRNG)
			fnMemMB[fnID] = mem
			workingSetMB += uint64(mem)
		}
		reqs[i] = scheduler.Request{
			ArrivalNs:    row.arrNs - t0,
			ExecDuration: time.Duration(row.durNs),
			FnID:         fnID,
			MemReqMB:     fnMemMB[fnID],
		}
	}

	return &Trace{
		Requests:        reqs,
		FnMemoryMB:      fnMemMB,
		WorkingSetMB:    workingSetMB,
		UniqueFunctions: uint32(len(fnIDMap)),
		DroppedRows:     dropped,
	}, nil
}

// LoadAzure2021 opens path and delegates to ParseAzure2021.
func LoadAzure2021(path string, dist *MemoryDist, opts AzureTraceOptions) (*Trace, error) {
	f, err := os.Open(path)
	if err != nil {
		return nil, fmt.Errorf("sim: open Azure 2021 trace %q: %w", path, err)
	}
	defer f.Close()
	return ParseAzure2021(f, dist, opts)
}

func newSeededRNG(seed uint64) *rand.Rand {
	return rand.New(rand.NewPCG(seed, seed^0x9e3779b97f4a7c15))
}

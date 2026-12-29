package main

import (
	"bytes"
	"encoding/csv"
	"encoding/json"
	"path/filepath"
	"strings"
	"testing"

	"faastq/pkg/sim"
)

func TestCLISyntheticJSONAndCSV(t *testing.T) {
	var outJSON, errBuf bytes.Buffer
	err := run([]string{
		"--policy", "round-robin",
		"--workload", "zipf",
		"--workers", "4",
		"--oversub", "1.5",
		"--num-functions", "16",
		"--num-requests", "200",
		"--rps", "50",
		"--warmup", "1s",
		"--seed", "42",
		"--format", "json",
	}, &outJSON, &errBuf)
	if err != nil {
		t.Fatalf("run JSON failed: %v (stderr=%s)", err, errBuf.String())
	}

	var rep sim.Report
	if err := json.Unmarshal(outJSON.Bytes(), &rep); err != nil {
		t.Fatalf("json.Unmarshal: %v", err)
	}
	if rep.TotalArrivals != 200 || rep.Meta.Policy != "round-robin" {
		t.Fatalf("unexpected report: %+v", rep)
	}
	if rep.DecisionLatencySamples != 200 {
		t.Fatalf("DecisionLatencySamples = %d, want 200", rep.DecisionLatencySamples)
	}

	// CSV file output inferred from .csv extension.
	csvPath := filepath.Join(t.TempDir(), "report.csv")
	errBuf.Reset()
	err = run([]string{
		"--policy", "round-robin",
		"--workload", "zipf",
		"--workers", "4",
		"--num-functions", "16",
		"--num-requests", "100",
		"--warmup", "0s",
		"--seed", "42",
		"--out", csvPath,
	}, &bytes.Buffer{}, &errBuf)
	if err != nil {
		t.Fatalf("run CSV failed: %v", err)
	}

	// Verify unknown policy fails cleanly.
	errBuf.Reset()
	err = run([]string{"--policy", "nonexistent"}, &bytes.Buffer{}, &errBuf)
	if err == nil || !strings.Contains(err.Error(), "unknown --policy") {
		t.Fatalf("expected unknown --policy error, got %v", err)
	}

	// Verify CSV format written to stdout parses cleanly.
	var outCSV bytes.Buffer
	err = run([]string{
		"--policy", "round-robin",
		"--workload", "zipf",
		"--workers", "2",
		"--num-functions", "8",
		"--num-requests", "50",
		"--warmup", "0s",
		"--seed", "7",
		"--format", "csv",
	}, &outCSV, &errBuf)
	if err != nil {
		t.Fatalf("run stdout CSV failed: %v", err)
	}
	rows, err := csv.NewReader(&outCSV).ReadAll()
	if err != nil {
		t.Fatalf("csv.ReadAll: %v", err)
	}
	if len(rows) != 2 || len(rows[0]) != len(sim.CSVHeaders()) {
		t.Fatalf("unexpected CSV output: rows=%d cols=%d", len(rows), len(rows[0]))
	}
}

func TestCLIValidationAndHelp(t *testing.T) {
	// --help returns nil (exit 0) instead of failing with flag.ErrHelp.
	var out, errBuf bytes.Buffer
	if err := run([]string{"--help"}, &out, &errBuf); err != nil {
		t.Fatalf("expected nil error on --help, got %v", err)
	}

	// Non-finite --burst must fail validation.
	for _, bad := range []string{"NaN", "Inf", "-Inf", "0.5"} {
		errBuf.Reset()
		err := run([]string{
			"--workload", "zipf",
			"--num-functions", "8",
			"--num-requests", "10",
			"--burst", bad,
		}, &out, &errBuf)
		if err == nil {
			t.Errorf("expected error for --burst %s, got nil", bad)
		}
	}

	// Oversized uint32 counts must fail validation before narrowing conversion.
	for _, args := range [][]string{
		{"--workers", "4294967296"},
		{"--cpus", "4294967296"},
		{"--num-functions", "4294967296"},
	} {
		errBuf.Reset()
		if err := run(args, &out, &errBuf); err == nil {
			t.Errorf("expected uint32 range error for %v, got nil", args)
		}
	}

	// Realized oversubscription reflects actual rounded workerRAM.
	out.Reset()
	errBuf.Reset()
	err := run([]string{
		"--policy", "round-robin",
		"--workload", "zipf",
		"--workers", "3",
		"--oversub", "1.5",
		"--num-functions", "8",
		"--num-requests", "20",
		"--warmup", "0s",
		"--seed", "42",
		"--format", "json",
	}, &out, &errBuf)
	if err != nil {
		t.Fatalf("run oversub check failed: %v", err)
	}
	var rep sim.Report
	if err := json.Unmarshal(out.Bytes(), &rep); err != nil {
		t.Fatalf("json.Unmarshal: %v", err)
	}
	wantRealized := float64(rep.Meta.WorkingSetMB) / float64(uint64(rep.Meta.Workers)*rep.Meta.WorkerRAMMB)
	if diff := rep.Meta.OversubRatio - wantRealized; diff < -1e-9 || diff > 1e-9 {
		t.Fatalf("OversubRatio = %.9f, want realized %.9f", rep.Meta.OversubRatio, wantRealized)
	}
}

func TestCLIAllStaticBaselinesDeterministic(t *testing.T) {
	baselines := []string{
		"ch-bl",
		"least-loaded",
		"greedy-packing",
		"hermod-hybrid",
		"vanilla-hiku",
	}

	for _, policy := range baselines {
		t.Run(policy, func(t *testing.T) {
			args := []string{
				"--policy", policy,
				"--workload", "zipf",
				"--workers", "6",
				"--oversub", "1.5",
				"--num-functions", "24",
				"--num-requests", "400",
				"--rps", "80",
				"--warmup", "1s",
				"--seed", "2026",
				"--format", "json",
			}

			var out1, out2, err1, err2 bytes.Buffer
			if err := run(args, &out1, &err1); err != nil {
				t.Fatalf("run 1 (%s) failed: %v (stderr=%s)", policy, err, err1.String())
			}
			if err := run(args, &out2, &err2); err != nil {
				t.Fatalf("run 2 (%s) failed: %v (stderr=%s)", policy, err, err2.String())
			}

			var rep1, rep2 sim.Report
			if err := json.Unmarshal(out1.Bytes(), &rep1); err != nil {
				t.Fatalf("unmarshal rep1: %v", err)
			}
			if err := json.Unmarshal(out2.Bytes(), &rep2); err != nil {
				t.Fatalf("unmarshal rep2: %v", err)
			}
			if rep1.Meta.Policy != policy || rep1.TotalArrivals != 400 {
				t.Fatalf("unexpected metadata/arrivals for %s: %+v", policy, rep1)
			}
			if policy == "greedy-packing" && rep1.OOMs != 0 {
				t.Fatalf("greedy-packing must enforce FreeRAMMB >= memReqMB with 0 OOMs, got %d", rep1.OOMs)
			}

			// Zero out wall-clock decision-latency fields (the only host-timing
			// fields recorded by timingScheduler outside pkg/sim), then assert
			// byte-identical JSON serialization across identical seeds.
			zeroDecisionTiming := func(r *sim.Report) {
				r.DecisionP50Ns = 0
				r.DecisionP99Ns = 0
				r.DecisionP999Ns = 0
			}
			zeroDecisionTiming(&rep1)
			zeroDecisionTiming(&rep2)

			var norm1, norm2 bytes.Buffer
			if err := rep1.WriteJSON(&norm1); err != nil {
				t.Fatalf("WriteJSON rep1: %v", err)
			}
			if err := rep2.WriteJSON(&norm2); err != nil {
				t.Fatalf("WriteJSON rep2: %v", err)
			}
			if !bytes.Equal(norm1.Bytes(), norm2.Bytes()) {
				t.Fatalf("non-deterministic JSON report for %s across identical seeds", policy)
			}

			var csv1, csv2 bytes.Buffer
			if err := rep1.WriteCSV(&csv1, true); err != nil {
				t.Fatalf("WriteCSV rep1: %v", err)
			}
			if err := rep2.WriteCSV(&csv2, true); err != nil {
				t.Fatalf("WriteCSV rep2: %v", err)
			}
			if !bytes.Equal(csv1.Bytes(), csv2.Bytes()) {
				t.Fatalf("non-deterministic CSV report for %s across identical seeds", policy)
			}
		})
	}
}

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

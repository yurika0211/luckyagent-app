package main

import (
	"testing"

	"github.com/yurika0211/luckyagent-tools/memory"
)

func TestExpandScenarios(t *testing.T) {
	got, err := expandScenarios("all")
	if err != nil {
		t.Fatalf("expandScenarios: %v", err)
	}
	want := []string{"lexical", "graph", "temporal", "scale", "route", "tidal"}
	if len(got) != len(want) {
		t.Fatalf("expected %d scenarios, got %#v", len(want), got)
	}
	for i := range want {
		if got[i] != want[i] {
			t.Fatalf("scenario %d = %q, want %q", i, got[i], want[i])
		}
	}
}

func TestEvaluateEntriesComputesQualityMetrics(t *testing.T) {
	query := benchQuery{
		WantIDs:   []string{"a", "b"},
		ForbidIDs: []string{"stale"},
	}
	entries := []memory.Entry{
		{ID: "noise"},
		{ID: "a"},
		{ID: "stale"},
	}

	got := evaluateEntries(query, entries, 3)
	if got.ResultCount != 3 {
		t.Fatalf("ResultCount = %d", got.ResultCount)
	}
	if got.HitCount != 1 {
		t.Fatalf("HitCount = %d", got.HitCount)
	}
	if got.ForbidHitCount != 1 {
		t.Fatalf("ForbidHitCount = %d", got.ForbidHitCount)
	}
	if got.RecallAtK != 0.5 {
		t.Fatalf("RecallAtK = %v", got.RecallAtK)
	}
	if got.PrecisionAtK != float64(1)/float64(3) {
		t.Fatalf("PrecisionAtK = %v", got.PrecisionAtK)
	}
	if got.MRR != 0.5 {
		t.Fatalf("MRR = %v", got.MRR)
	}
}

func TestSummarizeRecordsDetectsGraphLift(t *testing.T) {
	cfg := benchConfig{
		Variant:      "test",
		Dataset:      "synthetic",
		Size:         100,
		Rounds:       1,
		MinRecall:    0.5,
		MaxNoise:     1.0,
		MaxStaleHits: 0,
	}
	records := []benchRecord{
		{
			Mode:          "graph_off",
			DurationNS:    100,
			ExpectedCount: 2,
			RecallAtK:     0.5,
			NoiseAtK:      0.5,
			Clean:         true,
			QualityPass:   true,
		},
		{
			Mode:          "graph_on",
			DurationNS:    200,
			ExpectedCount: 2,
			RecallAtK:     1.0,
			NoiseAtK:      0.25,
			Clean:         true,
			QualityPass:   true,
		},
	}

	got := summarizeRecords(cfg, "graph", records)
	if !got.Clean || !got.QualityPass {
		t.Fatalf("expected clean quality summary: %#v", got)
	}
	if got.GraphRecallLift != 0.5 {
		t.Fatalf("GraphRecallLift = %v", got.GraphRecallLift)
	}
	if got.AvgGraphOnDurationNS != 200 || got.AvgGraphOffDurationNS != 100 {
		t.Fatalf("unexpected graph durations: %#v", got)
	}
}

func TestSyntheticDatasetLoadsMemoryStore(t *testing.T) {
	cfg := benchConfig{
		Dataset:     "synthetic",
		Size:        32,
		Seed:        42,
		KeepDataset: false,
	}
	ds, cleanup, err := loadSyntheticDataset(cfg)
	if err != nil {
		t.Fatalf("loadSyntheticDataset: %v", err)
	}
	defer cleanup()

	if ds.Store == nil {
		t.Fatalf("expected store")
	}
	if ds.Size < 32 {
		t.Fatalf("expected at least 32 notes, got %d", ds.Size)
	}
	if len(ds.QueriesForScenario("graph", "")) == 0 {
		t.Fatalf("expected graph queries")
	}
	if len(ds.QueriesForScenario("tidal", "")) == 0 {
		t.Fatalf("expected tidal queries")
	}
	results := ds.Store.Activate("telegram channel", memory.ActivationOptions{Limit: 3, IncludeGraph: true})
	if len(results) == 0 {
		t.Fatalf("expected activation results")
	}
}

func TestTidalScenarioReportsMRRLift(t *testing.T) {
	cfg := benchConfig{
		Variant:      "test",
		Dataset:      "synthetic",
		Size:         100,
		Rounds:       1,
		MinRecall:    0.5,
		MaxNoise:     1.0,
		MaxStaleHits: 0,
	}
	records := []benchRecord{
		{
			Mode:          "tidal_off",
			DurationNS:    100,
			ExpectedCount: 1,
			RecallAtK:     1.0,
			MRR:           0.5,
			NoiseAtK:      0.5,
			StaleHitRate:  0.25,
			Clean:         true,
			QualityPass:   true,
		},
		{
			Mode:          "tidal_on",
			DurationNS:    200,
			ExpectedCount: 1,
			RecallAtK:     1.0,
			MRR:           1.0,
			NoiseAtK:      0.5,
			StaleHitRate:  0.10,
			Clean:         true,
			QualityPass:   true,
		},
	}

	got := summarizeRecords(cfg, "tidal", records)
	if got.TidalMRRLift != 0.5 {
		t.Fatalf("TidalMRRLift = %v", got.TidalMRRLift)
	}
	if got.AvgTidalOnDurationNS != 200 || got.AvgTidalOffDurationNS != 100 {
		t.Fatalf("unexpected tidal durations: %#v", got)
	}
	if got.TidalStaleRateDelta >= 0 {
		t.Fatalf("expected tidal stale rate not to increase: %#v", got)
	}
}

// The old TestAllSummaryIgnoresTidalControlGroupDirtyRecords asserted that a
// dirty tidal arm left the summary clean. That locked in the defect reported in
// issue #529: stale suppression could fail every round and still report
// clean=true. The gate now grades the experimental arm only, and the control
// arm is excluded explicitly rather than by an "all tidal" escape hatch.

func TestAllSummaryIgnoresTidalControlArmOnly(t *testing.T) {
	cfg := benchConfig{
		Variant:      "test",
		Dataset:      "synthetic",
		Size:         100,
		Rounds:       1,
		MinRecall:    0.5,
		MaxNoise:     0.5,
		MaxStaleHits: 0,
	}
	records := []benchRecord{
		{
			Scenario:      "graph",
			Mode:          "graph_on",
			DurationNS:    100,
			ExpectedCount: 1,
			RecallAtK:     1.0,
			NoiseAtK:      0.4,
			Clean:         true,
		},
		{
			// Control arm: stale suppression deliberately off.
			Scenario:       "tidal",
			Mode:           "tidal_off",
			DurationNS:     100,
			ExpectedCount:  1,
			RecallAtK:      1.0,
			MRR:            0.5,
			NoiseAtK:       0.8,
			StaleHitRate:   0.25,
			ForbidHitCount: 1,
			Clean:          false,
		},
		{
			Scenario:      "tidal",
			Mode:          "tidal_on",
			DurationNS:    100,
			ExpectedCount: 1,
			RecallAtK:     1.0,
			MRR:           1.0,
			NoiseAtK:      0.4,
			StaleHitRate:  0.10,
			Clean:         true,
		},
	}

	got := summarizeRecords(cfg, "all", records)
	if !got.Clean || !got.QualityPass {
		t.Fatalf("control arm must not fail the gate: %#v", got.GateFailures)
	}
	if got.TidalMRRLift <= 0 || got.TidalStaleRateDelta > 0 {
		t.Fatalf("expected tidal comparison metrics, got %#v", got)
	}
}

func TestTidalOnStaleHitsFailTheGate(t *testing.T) {
	cfg := benchConfig{
		Variant:      "test",
		Dataset:      "synthetic",
		Size:         100,
		Rounds:       1,
		MinRecall:    0.5,
		MaxNoise:     0.5,
		MaxStaleHits: 0,
	}
	records := []benchRecord{
		{
			Scenario:      "tidal",
			Mode:          "tidal_off",
			DurationNS:    100,
			ExpectedCount: 1,
			RecallAtK:     1.0,
			MRR:           0.5,
			NoiseAtK:      0.8,
			StaleHitRate:  0.25,
			Clean:         false,
		},
		{
			// Experimental arm returning a forbidden note is a real defect.
			Scenario:       "tidal",
			Mode:           "tidal_on",
			DurationNS:     100,
			ExpectedCount:  1,
			RecallAtK:      1.0,
			MRR:            1.0,
			NoiseAtK:       0.4,
			StaleHitRate:   0.10,
			ForbidHitCount: 1,
			Clean:          false,
		},
	}

	got := summarizeRecords(cfg, "all", records)
	if got.Clean || got.QualityPass {
		t.Fatalf("tidal_on stale hits must fail the gate: %#v", got)
	}
	if !containsFailure(got.GateFailures, "forbid_hits=1") {
		t.Fatalf("expected forbid_hits failure, got %#v", got.GateFailures)
	}
}

func TestNoiseBreachFailsTheGate(t *testing.T) {
	cfg := benchConfig{
		MinRecall:    0.5,
		MaxNoise:     0.5,
		MaxStaleHits: 0,
	}
	records := []benchRecord{
		{
			Scenario:      "graph",
			Mode:          "graph_on",
			DurationNS:    100,
			ExpectedCount: 1,
			RecallAtK:     1.0,
			NoiseAtK:      0.9,
			Clean:         true,
		},
	}

	got := summarizeRecords(cfg, "graph", records)
	if got.QualityPass {
		t.Fatalf("noise 0.90 above 0.50 must fail, got %#v", got)
	}
	if !containsFailure(got.GateFailures, "noise@k=0.90 > 0.50") {
		t.Fatalf("expected noise failure naming both numbers, got %#v", got.GateFailures)
	}
	if got.Clean {
		t.Fatalf("a failed gate must not report clean")
	}
}

func TestForbidHitsOutsideControlFailTheGate(t *testing.T) {
	cfg := benchConfig{
		MinRecall:    0.5,
		MaxNoise:     0.5,
		MaxStaleHits: 0,
	}
	records := []benchRecord{
		{
			Scenario:       "lexical",
			Mode:           "lexical",
			DurationNS:     100,
			ExpectedCount:  1,
			RecallAtK:      1.0,
			NoiseAtK:       0.2,
			ForbidHitCount: 2,
			Clean:          false,
		},
	}

	got := summarizeRecords(cfg, "lexical", records)
	if got.QualityPass {
		t.Fatalf("forbid hits must fail the gate: %#v", got)
	}
	if !containsFailure(got.GateFailures, "forbid_hits=2") {
		t.Fatalf("expected forbid_hits=2 failure, got %#v", got.GateFailures)
	}
}

func TestTidalStaleRateIncreaseFailsTheGate(t *testing.T) {
	cfg := benchConfig{
		MinRecall:    0.5,
		MaxNoise:     1.0,
		MaxStaleHits: 0,
	}
	records := []benchRecord{
		{
			Scenario:      "tidal",
			Mode:          "tidal_off",
			DurationNS:    100,
			ExpectedCount: 1,
			RecallAtK:     1.0,
			MRR:           1.0,
			NoiseAtK:      0.2,
			StaleHitRate:  0.10,
			Clean:         true,
		},
		{
			Scenario:      "tidal",
			Mode:          "tidal_on",
			DurationNS:    100,
			ExpectedCount: 1,
			RecallAtK:     1.0,
			MRR:           1.0,
			NoiseAtK:      0.2,
			StaleHitRate:  0.25,
			Clean:         true,
		},
	}

	got := summarizeRecords(cfg, "tidal", records)
	if got.QualityPass {
		t.Fatalf("suppression that raises stale rate must fail: %#v", got)
	}
	if !containsFailure(got.GateFailures, "tidal stale_rate_delta=0.15 > 0") {
		t.Fatalf("expected stale_rate_delta failure, got %#v", got.GateFailures)
	}
}

// A query with no expected ids cannot assert recall. It used to report 1.00
// recall and 0.00 noise, which made an unmeasured query look flawless.
func TestEvaluateEntriesWithoutExpectationsIsNotPerfect(t *testing.T) {
	query := benchQuery{ForbidIDs: []string{"stale"}}
	entries := []memory.Entry{{ID: "whatever"}, {ID: "another"}}

	got := evaluateEntries(query, entries, 6)
	if !got.NoExpectation {
		t.Fatalf("expected NoExpectation to be set: %#v", got)
	}
	if got.RecallAtK != 0 || got.MRR != 0 || got.NDCGAtK != 0 {
		t.Fatalf("want-less query must not score as perfect: %#v", got)
	}
}

// The scale scenario measures latency against a fixed anchor. Without want ids
// it asserted nothing, so recall was hardcoded and noise was pinned at 1.00.
func TestScaleAnchorQueryCarriesGroundTruth(t *testing.T) {
	var anchor *benchQuery
	for _, query := range syntheticQueries() {
		if query.ID == "scale_anchor" {
			q := query
			anchor = &q
			break
		}
	}
	if anchor == nil {
		t.Fatalf("scale_anchor query missing")
	}
	if len(anchor.WantIDs) != 1 || anchor.WantIDs[0] != "mem_bench_scale_anchor" {
		t.Fatalf("scale_anchor WantIDs = %#v", anchor.WantIDs)
	}
	if anchor.Scenario != "scale" {
		t.Fatalf("scale_anchor scenario = %q", anchor.Scenario)
	}
}

// A forbidden memory in the results is not clean regardless of averages.
func TestRecordCleanFailsOnForbiddenHit(t *testing.T) {
	record := benchRecord{ForbidHitCount: 1}
	markRecordQuality(&record, benchConfig{MinRecall: 0.65, MaxNoise: 0.6, MaxStaleHits: 0})
	if record.Clean {
		t.Fatalf("forbidden hit must not be clean: %#v", record)
	}
	if record.QualityPass {
		t.Fatalf("forbidden hit must not pass quality: %#v", record)
	}
}

func TestRouteRiskAndToolRecallBreachFailsTheGate(t *testing.T) {
	cfg := benchConfig{
		MinRecall:    0.65,
		MaxNoise:     0.60,
		MaxStaleHits: 0,
	}
	records := []benchRecord{
		{
			Scenario:      "route",
			Mode:          "route",
			DurationNS:    100,
			ExpectedCount: 3,
			RecallAtK:     1.0,
			NoiseAtK:      0.2,
			ExpectedRisk:  4,
			RiskRecall:    0.50,
			ExpectedTools: 2,
			ToolRecall:    0.50,
			Clean:         true,
		},
	}

	got := summarizeRecords(cfg, "route", records)
	if got.QualityPass || got.Clean {
		t.Fatalf("low route risk/tool recall must fail the gate: %#v", got)
	}
	if !containsFailure(got.GateFailures, "risk_recall=0.50 < 0.65") {
		t.Fatalf("expected risk_recall failure, got %#v", got.GateFailures)
	}
	if !containsFailure(got.GateFailures, "tool_recall=0.50 < 0.65") {
		t.Fatalf("expected tool_recall failure, got %#v", got.GateFailures)
	}
}

func TestTidalMRRLiftDropFailsTheGate(t *testing.T) {
	cfg := benchConfig{
		MinRecall:    0.5,
		MaxNoise:     1.0,
		MaxStaleHits: 0,
	}
	records := []benchRecord{
		{
			Scenario:      "tidal",
			Mode:          "tidal_off",
			DurationNS:    100,
			ExpectedCount: 1,
			RecallAtK:     1.0,
			MRR:           1.0,
			NoiseAtK:      0.2,
			StaleHitRate:  0.10,
			Clean:         true,
		},
		{
			Scenario:      "tidal",
			Mode:          "tidal_on",
			DurationNS:    100,
			ExpectedCount: 1,
			RecallAtK:     1.0,
			MRR:           0.75,
			NoiseAtK:      0.2,
			StaleHitRate:  0.10,
			Clean:         true,
		},
	}

	got := summarizeRecords(cfg, "tidal", records)
	if got.QualityPass || got.Clean {
		t.Fatalf("negative tidal MRR lift must fail the gate: %#v", got)
	}
	if !containsFailure(got.GateFailures, "tidal mrr_lift=-0.25 < 0") {
		t.Fatalf("expected tidal mrr_lift failure, got %#v", got.GateFailures)
	}
}

func TestGraphOffDirtyControlArmDoesNotFailTheGate(t *testing.T) {
	cfg := benchConfig{
		MinRecall:    0.65,
		MaxNoise:     0.60,
		MaxStaleHits: 0,
	}
	records := []benchRecord{
		{
			Scenario:       "graph",
			Mode:           "graph_off",
			DurationNS:     100,
			ExpectedCount:  3,
			RecallAtK:      0.33,
			NoiseAtK:       0.90,
			ForbidHitCount: 2,
			Clean:          false,
		},
		{
			Scenario:      "graph",
			Mode:          "graph_on",
			DurationNS:    150,
			ExpectedCount: 3,
			RecallAtK:     1.0,
			NoiseAtK:      0.40,
			Clean:         true,
		},
	}

	got := summarizeRecords(cfg, "graph", records)
	if !got.Clean || !got.QualityPass {
		t.Fatalf("dirty graph_off control arm must not poison summary: %#v", got)
	}
	if len(got.GateFailures) != 0 {
		t.Fatalf("expected no gate failures, got %#v", got.GateFailures)
	}
}

func TestWantlessRecordsExcludedFromGateNoiseAndAssertedRecords(t *testing.T) {
	cfg := benchConfig{
		MinRecall:    0.65,
		MaxNoise:     0.50,
		MaxStaleHits: 0,
	}
	records := []benchRecord{
		{
			Scenario:      "lexical",
			Mode:          "lexical",
			DurationNS:    100,
			ExpectedCount: 1,
			RecallAtK:     1.0,
			PrecisionAtK:  0.75,
			MRR:           1.0,
			NDCGAtK:       1.0,
			NoiseAtK:      0.25,
			Clean:         true,
		},
		{
			// Want-less query (e.g. real dataset): NoExpectation=true, NoiseAtK=1.0
			Scenario:      "scale",
			Mode:          "scale",
			DurationNS:    200,
			ExpectedCount: 0,
			NoExpectation: true,
			RecallAtK:     0,
			PrecisionAtK:  0,
			MRR:           0,
			NDCGAtK:       0,
			NoiseAtK:      1.0,
			Clean:         true,
		},
	}

	got := summarizeRecords(cfg, "all", records)
	if got.Records != 2 {
		t.Fatalf("Records = %d, want 2", got.Records)
	}
	if got.AssertedRecords != 1 {
		t.Fatalf("AssertedRecords = %d, want 1", got.AssertedRecords)
	}
	if got.AvgRecallAtK != 1.0 || got.AvgNoiseAtK != 0.25 || got.GateNoiseAtK != 0.25 {
		t.Fatalf("want-less record polluted averages: recall=%v avg_noise=%v gate_noise=%v", got.AvgRecallAtK, got.AvgNoiseAtK, got.GateNoiseAtK)
	}
	if !got.Clean || !got.QualityPass {
		t.Fatalf("want-less record must not fail noise gate: %#v", got)
	}
}

func TestUncleanNonControlRecordAlwaysFailsTheGate(t *testing.T) {
	cfg := benchConfig{
		MinRecall:    0.50,
		MaxNoise:     0.60,
		MaxStaleHits: 0,
	}
	records := []benchRecord{
		{
			Scenario:      "lexical",
			Mode:          "lexical",
			DurationNS:    100,
			ExpectedCount: 1,
			RecallAtK:     1.0,
			NoiseAtK:      0.20,
			Clean:         false,
		},
	}

	got := summarizeRecords(cfg, "lexical", records)
	if got.Clean || got.QualityPass {
		t.Fatalf("unclean non-control record must fail gate: %#v", got)
	}
	if !containsFailure(got.GateFailures, "unclean record") {
		t.Fatalf("expected unclean record failure, got %#v", got.GateFailures)
	}
}

func TestMaxStaleHitsThresholdHonored(t *testing.T) {
	records := []benchRecord{
		{
			Scenario:       "lexical",
			Mode:           "lexical",
			DurationNS:     100,
			ExpectedCount:  1,
			RecallAtK:      1.0,
			NoiseAtK:       0.20,
			ForbidHitCount: 1,
			Clean:          true,
		},
		{
			Scenario:       "temporal",
			Mode:           "temporal",
			DurationNS:     100,
			ExpectedCount:  1,
			RecallAtK:      1.0,
			NoiseAtK:       0.20,
			ForbidHitCount: 1,
			Clean:          true,
		},
	}

	pass := summarizeRecords(benchConfig{MinRecall: 0.5, MaxNoise: 0.6, MaxStaleHits: 2}, "all", records)
	if !pass.QualityPass || !pass.Clean {
		t.Fatalf("forbid_hits=2 within MaxStaleHits=2 should pass: %#v", pass)
	}

	fail := summarizeRecords(benchConfig{MinRecall: 0.5, MaxNoise: 0.6, MaxStaleHits: 1}, "all", records)
	if fail.QualityPass || fail.Clean {
		t.Fatalf("forbid_hits=2 above MaxStaleHits=1 should fail: %#v", fail)
	}
	if !containsFailure(fail.GateFailures, "forbid_hits=2 > 1") {
		t.Fatalf("expected forbid_hits=2 > 1 failure, got %#v", fail.GateFailures)
	}
}

func containsFailure(failures []string, want string) bool {
	for _, f := range failures {
		if f == want {
			return true
		}
	}
	return false
}

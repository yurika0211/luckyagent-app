package main

import (
	"testing"
	"time"

	"github.com/yurika0211/luckyagent-tools/memory"
)

// Dataset creation, disk I/O and earlier scenarios can take several seconds.
// Crossing a delay-bin edge must not turn off the pretrained feedback.
func TestTidalFeedbackSurvivesBenchmarkSetup(t *testing.T) {
	notes := syntheticNotes(benchConfig{Size: 32, Seed: 42})
	r := pretrainedTidalReranker()
	defer r.Close()
	now := time.Now().UTC()
	for _, q := range syntheticQueries() {
		if q.Scenario != "tidal" {
			continue
		}
		for _, id := range q.WantIDs {
			var input []memory.ActivationScore
			for _, n := range notes {
				if n.ID != id {
					continue
				}
				input = append(input, memory.ActivationScore{EntryID: id, Score: 1, Entry: memory.Entry{
					ID: n.ID, Content: n.Content, Category: n.Category, Tags: n.Tags,
					Aliases: n.Aliases, Tier: memory.TierMedium, CreatedAt: n.CreatedAt, AccessedAt: n.AccessedAt,
				}})
			}
			if len(input) != 1 {
				t.Fatalf("missing or duplicate fixture: %s", id)
			}
			for _, delay := range []time.Duration{0, 30 * time.Second, time.Minute * 10} {
				got := r.RerankMemoryActivations(q.Text, input, now.Add(delay))
				if len(got) != 1 || got[0].Components.TidalBoost <= 0 {
					t.Errorf("%s at +%v lost positive feedback", q.ID, delay)
				}
			}
		}
	}
}

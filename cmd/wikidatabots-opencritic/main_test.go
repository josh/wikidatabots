package main

import (
	"io"
	"log/slog"
	"os"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/josh/wikidatabots/internal/bot"
)

const e = "http://www.wikidata.org/entity/"

// Rendered by the Python version of this bot.
const (
	pythonAdd    = "\n<http://www.wikidata.org/entity/Q1> p:P444 [\n  ps:P444 \"95/100\";\n  pqe:P447 wd:Q21039459;\n  pqe:P459 wd:Q114712322;\n  pqe:P585 \"2025-10-06\"^^xsd:date;\n  pqve:P7887 [\n    rdf:type wikibase:QuantityValue;\n    wikibase:quantityAmount \"219\"^^xsd:decimal;\n    wikibase:quantityUnit wd:Q80698083\n  ];\n  prov:wasOnlyDerivedFrom [\n    pr:P248 wd:Q21039459;\n    pr:P2864 \"12090\";\n    pr:P813 \"2026-11-30\"^^xsd:date\n  ];\n  wikidatabots:editSummary \"Add OpenCritic review score\"\n].\n"
	pythonUpdate = "\n<http://www.wikidata.org/entity/statement/Q2-abc>\n  ps:P444 \"88%\";\n  pqe:P447 wd:Q21039459;\n  pqe:P459 wd:Q119576498;\n  pqe:P585 \"2017-09-18\"^^xsd:date;\n  pqve:P7887 [\n    rdf:type wikibase:QuantityValue;\n    wikibase:quantityAmount \"78\"^^xsd:decimal;\n    wikibase:quantityUnit wd:Q80698083\n  ];\n  prov:wasOnlyDerivedFrom [\n    pr:P248 wd:Q21039459;\n    pr:P2864 \"278\";\n    pr:P813 \"2026-11-15\"^^xsd:date\n  ];\n  wikidatabots:editSummary \"Update OpenCritic review score\".\n"
)

func days(y int, m time.Month, d int) *int32 {
	return new(int32(time.Date(y, m, d, 0, 0, 0, 0, time.UTC).Unix() / 86400))
}

func millis(y int, m time.Month, d int) *int64 {
	return new(time.Date(y, m, d, 15, 4, 5, 0, time.UTC).UnixMilli())
}

func TestRoundScore(t *testing.T) {
	for in, want := range map[float32]uint8{0.5: 0, 1.5: 2, 84.5: 84, 85.5: 86, 95.097565: 95, 99.6: 100} {
		got, err := roundScore(in)
		if err != nil || got != want {
			t.Errorf("roundScore(%v) = %d, %v; want %d", in, got, err, want)
		}
	}
	for _, in := range []float32{-1, 255.6} {
		if _, err := roundScore(in); err == nil {
			t.Errorf("roundScore(%v): expected error", in)
		}
	}
}

func TestReviewStatementsMatchPython(t *testing.T) {
	games := map[uint32]game{
		12090: {topCriticScore: new(float32(95.097565)), numReviews: new(uint16(219)), latestReviewDate: days(2025, 10, 6), retrievedAt: millis(2026, 11, 30)},
		278:   {percentRecommended: new(float32(88.4)), numReviews: new(uint16(78)), latestReviewDate: days(2017, 9, 18), retrievedAt: millis(2026, 11, 15)},
	}
	none := func(string) bool { return false }

	got, err := reviewStatements(methods[0], []wdScore{{item: e + "Q1", opencriticID: 12090}}, games, none)
	if err != nil || !slices.Equal(got, []string{pythonAdd}) {
		t.Errorf("add: got %q, %v", got, err)
	}
	got, err = reviewStatements(methods[1], []wdScore{{
		item: e + "Q2", statement: e + "statement/Q2-abc", reviewScore: "87%", opencriticID: 278, numberOfReviews: 78, hasNumber: true,
	}}, games, none)
	if err != nil || !slices.Equal(got, []string{pythonUpdate}) {
		t.Errorf("update: got %q, %v", got, err)
	}
}

func TestReviewStatementsFilters(t *testing.T) {
	g := game{topCriticScore: new(float32(80)), percentRecommended: new(float32(0)), numReviews: new(uint16(50)), latestReviewDate: days(2026, 1, 1), retrievedAt: millis(2026, 2, 1)}
	games := map[uint32]game{1: g}
	blocklist := bot.Blocklist{"Q9": true}
	tests := []struct {
		name  string
		score wdScore
		want  bool
	}{
		{"same score, reviews within threshold", wdScore{item: e + "Q1", statement: "s", reviewScore: "80/100", opencriticID: 1, numberOfReviews: 40, hasNumber: true}, false},
		{"reviews over threshold", wdScore{item: e + "Q1", statement: "s", reviewScore: "80/100", opencriticID: 1, numberOfReviews: 39, hasNumber: true}, true},
		{"score changed", wdScore{item: e + "Q1", statement: "s", reviewScore: "79/100", opencriticID: 1, numberOfReviews: 50, hasNumber: true}, true},
		{"no review count", wdScore{item: e + "Q1", statement: "s", reviewScore: "80/100", opencriticID: 1}, true},
		{"blocked", wdScore{item: e + "Q9", opencriticID: 1}, false},
		{"not in index", wdScore{item: e + "Q1", opencriticID: 2}, false},
	}
	for _, tt := range tests {
		got, err := reviewStatements(methods[0], []wdScore{tt.score}, games, blocklist.Skip)
		if err != nil {
			t.Fatal(err)
		}
		if (len(got) == 1) != tt.want {
			t.Errorf("%s: got %d statements", tt.name, len(got))
		}
	}

	got, err := reviewStatements(methods[1], []wdScore{{item: e + "Q1", opencriticID: 1}}, games, blocklist.Skip)
	if err != nil || len(got) != 0 {
		t.Errorf("zero percent recommended: got %d statements, %v", len(got), err)
	}
	noReviews := g
	noReviews.numReviews = new(uint16(0))
	got, err = reviewStatements(methods[0], []wdScore{{item: e + "Q1", opencriticID: 1}}, map[uint32]game{1: noReviews}, blocklist.Skip)
	if err != nil || len(got) != 0 {
		t.Errorf("zero reviews: got %d statements, %v", len(got), err)
	}
}

func TestWDScores(t *testing.T) {
	rows := [][]string{
		{e + "Q1", "10", "", "", "", ""},
		{e + "Q2", "20", e + "statement/Q2-a", "70/100", "2024-01-01T00:00:00Z", "45"},
		{e + "Q3", "30", e + "statement/Q3-a", "70/100", "", ""},
		{e + "Q3", "30", e + "statement/Q3-b", "71/100", "", ""},
	}
	got, err := wdScores(rows)
	if err != nil {
		t.Fatal(err)
	}
	want := []wdScore{
		{item: e + "Q1", opencriticID: 10},
		{item: e + "Q2", statement: e + "statement/Q2-a", reviewScore: "70/100", opencriticID: 20, numberOfReviews: 45, hasNumber: true},
	}
	if !slices.Equal(got, want) {
		t.Errorf("got %+v, want %+v", got, want)
	}
	if _, err := wdScores([][]string{{e + "Q1", "x", "", "", "", ""}}); err == nil {
		t.Error("expected an error for an invalid OpenCritic ID")
	}
}

func TestRequiredConfiguration(t *testing.T) {
	err := run(t.Context(), nil, func(string) string { return "" }, io.Discard, new(slog.LevelVar))
	if err == nil || !strings.Contains(err.Error(), "OPENCRITIC_INDEX_URL") {
		t.Errorf("got %v, want an error naming OPENCRITIC_INDEX_URL", err)
	}
}

func TestLoadIndex(t *testing.T) {
	source := os.Getenv("OPENCRITIC_INDEX_URL")
	if source == "" {
		t.Skip("OPENCRITIC_INDEX_URL not set")
	}
	games, err := loadIndex(t.Context(), source)
	if err != nil {
		t.Fatal(err)
	}
	g, ok := games[12090]
	if !ok {
		t.Fatal("Elden Ring (12090) missing from index")
	}
	if g.topCriticScore == nil || *g.topCriticScore < 90 || g.numReviews == nil || *g.numReviews == 0 || g.latestReviewDate == nil || g.retrievedAt == nil {
		t.Errorf("unexpected Elden Ring row: %+v", g)
	}
}

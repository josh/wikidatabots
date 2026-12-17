package main

import (
	"io"
	"log/slog"
	"os"
	"slices"
	"strings"
	"testing"

	"github.com/josh/wikidatabots/internal/bot"
)

func TestExtractNumericID(t *testing.T) {
	tests := []struct {
		pattern string
		in      string
		want    uint32
		ok      bool
	}{
		{"tt", "tt0111161", 111161, true},
		{"tt", "xtt12y", 12, true},
		{"tt", "nm0000001", 0, false},
		{"nm", "nm3718007", 3718007, true},
		{"tt", "tt99999999999", 0, false},
		{"tt", "tt12٣", 0, false},
		{"tt", "", 0, false},
	}
	for _, tt := range tests {
		k := movie
		if tt.pattern == "nm" {
			k = person
		}
		got, ok := extractNumericID(k.imdbID, tt.in)
		if got != tt.want || ok != tt.ok {
			t.Errorf("extractNumericID(%s, %q) = %d, %v; want %d, %v", tt.pattern, tt.in, got, ok, tt.want, tt.ok)
		}
	}
}

func TestWellFormedIMDbID(t *testing.T) {
	for _, tt := range []struct {
		k    kind
		id   string
		want bool
	}{
		{movie, "tt0111161", true},
		{tv, "tt0903747", true},
		{person, "nm3718007", true},
		{movie, "nm3718007", false},
		{movie, "https://www.imdb.com/fr/title/tt44738494/", false},
		{movie, "tt0111161 ", false},
	} {
		if got := tt.k.imdbExact.MatchString(tt.id); got != tt.want {
			t.Errorf("%s %q = %v, want %v", tt.k.name, tt.id, got, tt.want)
		}
	}
}

func TestCandidates(t *testing.T) {
	const e = "http://www.wikidata.org/entity/"
	rows := [][]string{
		{e + "Q1", "tt0000001", ""},
		{e + "Q2", "tt0000002", ""},
		{e + "Q2", "tt0000002", ""},
		{e + "Q3", "tt0000003", ""},
		{e + "Q4", "tt0000003", "123"},
		{e + "Q5", "tt0000005", "456"},
		{e + "Q6", "tt0000006", ""},
		{e + "Q7", "nm0000007", ""},
		{e + "Q8", "tt0000008", ""},
		{"", "tt0000009", ""},
	}
	blocklist := bot.Blocklist{"Q8": true}
	imdbID := func(s string) (uint32, bool) { return extractNumericID(movie.imdbID, s) }
	got, err := candidates(rows, imdbID, blocklist.Skip)
	if err != nil {
		t.Fatal(err)
	}
	want := []candidate{
		{item: e + "Q1", externalID: "tt0000001", numericID: 1},
		{item: e + "Q6", externalID: "tt0000006", numericID: 6},
	}
	if !slices.Equal(got, want) {
		t.Errorf("got %+v, want %+v", got, want)
	}

	if _, err := candidates([][]string{{e + "Q1", "tt1", "-5"}}, imdbID, blocklist.Skip); err == nil {
		t.Error("expected an error for an invalid TMDb ID")
	}
}

func TestUnclaimed(t *testing.T) {
	got := unclaimed([]match{
		{"Q1", 10},
		{"Q2", 20},
		{"Q3", 20},
		{"Q4", 30},
		{"Q5", 40},
	}, map[uint32]bool{30: true})
	want := []match{{"Q1", 10}, {"Q5", 40}}
	if !slices.Equal(got, want) {
		t.Errorf("got %+v, want %+v", got, want)
	}
}

func TestStatements(t *testing.T) {
	if got, want := addStatement(match{"http://www.wikidata.org/entity/Q1", 76600}, movie, "IMDb ID"),
		`<http://www.wikidata.org/entity/Q1> wdt:P4947 "76600" ; wikidatabots:editSummary "Add TMDb movie ID claim via associated IMDb ID" .`; got != want {
		t.Errorf("addStatement = %s", got)
	}
	if got, want := deprecateStatement(claim{"http://www.wikidata.org/entity/statement/Q1-abc", 4}, tv),
		`<http://www.wikidata.org/entity/statement/Q1-abc> wikibase:rank wikibase:DeprecatedRank ; pq:P2241 wd:Q21441764 ; wikidatabots:editSummary "Deprecate removed TMDB tv ID" .`; got != want {
		t.Errorf("deprecateStatement = %s", got)
	}
}

func TestRequiredConfiguration(t *testing.T) {
	env := map[string]string{}
	getenv := func(k string) string { return env[k] }
	runErr := func() string {
		err := run(t.Context(), nil, getenv, io.Discard, new(slog.LevelVar))
		if err == nil {
			return ""
		}
		return err.Error()
	}
	for _, name := range []string{"TMDB_MOVIE_INDEX_URL", "TMDB_TV_INDEX_URL", "TMDB_PERSON_INDEX_URL"} {
		if got := runErr(); !strings.Contains(got, name) {
			t.Errorf("got %q, want an error naming %s", got, name)
		}
		env[name] = "index.parquet"
	}
	if got := runErr(); !strings.Contains(got, "TMDB_API_URL or TMDB_API_KEY") {
		t.Errorf("got %q, want an error naming TMDB_API_URL", got)
	}
}

func testTMDB(t *testing.T) *tmdbClient {
	t.Helper()
	apiURL, apiKey := os.Getenv("TMDB_API_URL"), os.Getenv("TMDB_API_KEY")
	if apiURL == "" && apiKey == "" {
		t.Skip("TMDB_API_URL or TMDB_API_KEY not set")
	}
	c := newTMDBClient(apiURL, apiKey)
	if err := c.checkConfiguration(t.Context()); err != nil {
		t.Fatal(err)
	}
	return c
}

func TestTMDBExists(t *testing.T) {
	c := testTMDB(t)
	tests := []struct {
		kind string
		id   uint32
		want bool
	}{
		{"movie", 0, false},
		{"movie", 2, true},
		{"movie", 3, true},
		{"movie", 4, false},
		{"movie", 3106, false},
		{"collection", 2, false},
		{"collection", 87255, true},
	}
	for _, tt := range tests {
		got, err := c.exists(t.Context(), tt.kind, tt.id)
		if err != nil {
			t.Fatal(err)
		}
		if got != tt.want {
			t.Errorf("exists(%s, %d) = %v, want %v", tt.kind, tt.id, got, tt.want)
		}
	}
}

func TestTMDBFind(t *testing.T) {
	c := testTMDB(t)
	want := map[string][3]uint32{
		"tt1630029":  {76600, 0, 0},
		"tt14269590": {0, 120998, 0},
		"nm3718007":  {0, 0, 1674162},
		"https://www.imdb.com/fr/title/tt44738494/": {},
	}
	for id, ids := range want {
		for i, kind := range []string{"movie", "tv", "person"} {
			got, ok, err := c.find(t.Context(), id, "imdb_id", kind)
			if err != nil {
				t.Fatal(err)
			}
			if ok != (ids[i] != 0) || got != ids[i] {
				t.Errorf("find(%s, %s) = %d, %v; want %d", id, kind, got, ok, ids[i])
			}
		}
	}
}

func TestLoadIndex(t *testing.T) {
	source := os.Getenv("TMDB_MOVIE_INDEX_URL")
	if source == "" {
		t.Skip("TMDB_MOVIE_INDEX_URL not set")
	}
	idx, err := loadIndex(t.Context(), source, false,
		map[uint32]bool{111161: true, 4294967295: true},
		nil,
		map[uint32]bool{278: true},
	)
	if err != nil {
		t.Fatal(err)
	}
	if !idx.imdb[111161] || idx.imdb[4294967295] {
		t.Errorf("imdb = %v, want only 111161", idx.imdb)
	}
	if idx.failed[278] {
		t.Error("TMDb movie 278 marked as failed")
	}
}

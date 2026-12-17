package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"io"
	"log/slog"
	"regexp"
	"strconv"
	"strings"
	"time"

	"github.com/josh/wikidatabots/internal/bot"
	"github.com/parquet-go/parquet-go"
)

const maxRequests = 50_000

type kind struct {
	name        string
	pid         string
	label       string
	imdbID      *regexp.Regexp
	imdbExact   *regexp.Regexp
	imdbQueries []string
	tvdbQuery   string
}

var (
	movie = kind{
		name:        "movie",
		pid:         "P4947",
		label:       "TMDb movie ID",
		imdbID:      regexp.MustCompile(`tt(\p{Nd}+)`),
		imdbExact:   regexp.MustCompile(`^tt[0-9]+$`),
		imdbQueries: []string{movieIMDbQuery1, movieIMDbQuery2, movieIMDbQuery3},
	}
	tv = kind{
		name:        "tv",
		pid:         "P4983",
		label:       "TMDb TV series ID",
		imdbID:      regexp.MustCompile(`tt(\p{Nd}+)`),
		imdbExact:   regexp.MustCompile(`^tt[0-9]+$`),
		imdbQueries: []string{tvIMDbQuery1, tvIMDbQuery2},
		tvdbQuery:   tvTVDbQuery,
	}
	person = kind{
		name:        "person",
		pid:         "P4985",
		label:       "TMDb person ID",
		imdbID:      regexp.MustCompile(`nm(\p{Nd}+)`),
		imdbExact:   regexp.MustCompile(`^nm[0-9]+$`),
		imdbQueries: []string{personIMDbQuery1, personIMDbQuery2},
	}
)

const notDeprecatedQuery = `
SELECT ?statement ?id WHERE {
  ?statement ps:P0000 ?id.
  ?statement wikibase:rank ?rank.
  FILTER(?rank != wikibase:DeprecatedRank)
  FILTER(xsd:integer(?id))
}
`

const movieIMDbQuery1 = `
SELECT DISTINCT ?item ?imdb_id ?tmdb_id WHERE {
  ?item wdt:P345 ?imdb_id.

  # film
  ?item (wdt:P31/(wdt:P279*)) wd:Q11424.

  OPTIONAL {
    ?item wdt:P4947 ?tmdb_id.
    FILTER(xsd:integer(?tmdb_id))
  }
}
`

const movieIMDbQuery2 = `
SELECT DISTINCT ?item ?imdb_id ?tmdb_id WHERE {
  ?item wdt:P345 ?imdb_id.

  # film series
  ?item (wdt:P31/(wdt:P279*)) wd:Q24856.

  OPTIONAL {
    ?item wdt:P4947 ?tmdb_id.
    FILTER(xsd:integer(?tmdb_id))
  }
}
`

const movieIMDbQuery3 = `
SELECT DISTINCT ?item ?imdb_id ?tmdb_id WHERE {
  ?item wdt:P345 ?imdb_id.

  # television special
  ?item (wdt:P31/(wdt:P279*)) wd:Q1261214.

  OPTIONAL {
    ?item wdt:P4947 ?tmdb_id.
    FILTER(xsd:integer(?tmdb_id))
  }
}
`

const tvIMDbQuery1 = `
SELECT DISTINCT ?item ?imdb_id ?tmdb_id WHERE {
  ?item wdt:P345 ?imdb_id.

  # television program
  ?item (wdt:P31/(wdt:P279*)) wd:Q15416.

  OPTIONAL {
    ?item wdt:P4983 ?tmdb_id.
    FILTER(xsd:integer(?tmdb_id))
  }
}
`

const tvIMDbQuery2 = `
SELECT DISTINCT ?item ?imdb_id ?tmdb_id WHERE {
  ?item wdt:P345 ?imdb_id.

  # television series
  ?item (wdt:P31/(wdt:P279*)) wd:Q539842.

  OPTIONAL {
    ?item wdt:P4983 ?tmdb_id.
    FILTER(xsd:integer(?tmdb_id))
  }
}
`

const personIMDbQuery1 = `
SELECT DISTINCT ?item ?imdb_id ?tmdb_id WHERE {
  ?item wdt:P345 ?imdb_id.

  # human
  ?item wdt:P31 wd:Q5.

  OPTIONAL {
    ?item wdt:P4985 ?tmdb_id.
    FILTER(xsd:integer(?tmdb_id))
  }
}
`

const personIMDbQuery2 = `
SELECT DISTINCT ?item ?imdb_id ?tmdb_id WHERE {
  ?item wdt:P345 ?imdb_id.

  # group of humans
  ?item wdt:P31 wd:Q16334295.

  OPTIONAL {
    ?item wdt:P4985 ?tmdb_id.
    FILTER(xsd:integer(?tmdb_id))
  }
}
`

const tvTVDbQuery = `
SELECT DISTINCT ?item ?tvdb_id ?tmdb_id WHERE {
  ?item wdt:P4835 ?tvdb_id.

  # TMDb TV series ID subject type constraints
  VALUES ?class {
    wd:Q15416 # television program
    wd:Q5398426 # television series
  }
  ?item (wdt:P31/(wdt:P279*)) ?class.

  FILTER(xsd:integer(?tvdb_id))

  OPTIONAL {
    ?item wdt:P4983 ?tmdb_id.
    FILTER(xsd:integer(?tmdb_id))
  }
}
`

func parseOptionalUint32(s string) (uint32, bool, error) {
	if s == "" {
		return 0, false, nil
	}
	n, err := strconv.ParseUint(s, 10, 32)
	if err != nil {
		return 0, false, fmt.Errorf("invalid integer %q", s)
	}
	return uint32(n), true, nil
}

// extractNumericID returns the digits after the prefix in pattern, or false
// when there are none or they overflow uint32.
func extractNumericID(pattern *regexp.Regexp, s string) (uint32, bool) {
	m := pattern.FindStringSubmatch(s)
	if m == nil {
		return 0, false
	}
	n, err := strconv.ParseUint(m[1], 10, 32)
	if err != nil {
		return 0, false
	}
	return uint32(n), true
}

type candidate struct {
	item       string
	externalID string
	numericID  uint32
}

// candidates keeps rows of item, external ID and TMDb ID whose item lacks a
// TMDb ID and whose numeric external ID appears in no other row, including
// rows that do have a TMDb ID.
func candidates(rows [][]string, numericID func(string) (uint32, bool), skip func(string) bool) ([]candidate, error) {
	type parsed struct {
		candidate
		ok      bool
		hasTMDb bool
	}
	all := make([]parsed, 0, len(rows))
	counts := make(map[uint32]int, len(rows))
	for _, r := range rows {
		_, hasTMDb, err := parseOptionalUint32(r[2])
		if err != nil {
			return nil, err
		}
		p := parsed{candidate: candidate{item: r[0], externalID: r[1]}, hasTMDb: hasTMDb}
		p.numericID, p.ok = numericID(r[1])
		if p.ok {
			counts[p.numericID]++
		}
		all = append(all, p)
	}
	var out []candidate
	for _, p := range all {
		if p.ok && counts[p.numericID] == 1 && !p.hasTMDb && p.item != "" && p.externalID != "" && !skip(p.item) {
			out = append(out, p.candidate)
		}
	}
	return out, nil
}

type claim struct {
	statement string
	id        uint32
}

func parseClaims(rows [][]string) ([]claim, error) {
	claims := make([]claim, 0, len(rows))
	for _, r := range rows {
		id, ok, err := parseOptionalUint32(r[1])
		if err != nil {
			return nil, err
		}
		if ok && r[0] != "" {
			claims = append(claims, claim{statement: r[0], id: id})
		}
	}
	return claims, nil
}

type match struct {
	item   string
	tmdbID uint32
}

// unclaimed drops TMDb IDs matched to more than one item or already held by
// a non-deprecated statement.
func unclaimed(matches []match, inUse map[uint32]bool) []match {
	counts := make(map[uint32]int, len(matches))
	for _, m := range matches {
		counts[m.tmdbID]++
	}
	var out []match
	for _, m := range matches {
		if counts[m.tmdbID] == 1 && !inUse[m.tmdbID] {
			out = append(out, m)
		}
	}
	return out
}

type index struct {
	imdb   map[uint32]bool
	tvdb   map[uint32]bool
	failed map[uint32]bool
}

// loadIndex reads the TMDb index, keeping only the IMDb and TVDB IDs that
// are wanted and the wanted TMDb IDs whose last lookup failed.
func loadIndex(ctx context.Context, source string, hasTVDb bool, wantIMDb, wantTVDb, wantIDs map[uint32]bool) (index, error) {
	start := time.Now()
	data, err := bot.ReadSource(ctx, source)
	if err != nil {
		return index{}, err
	}
	columns := []bot.Column{
		{Name: "id", Kind: parquet.Int32},
		{Name: "success", Kind: parquet.Boolean},
		{Name: "imdb_numeric_id", Kind: parquet.Int32},
	}
	if hasTVDb {
		columns = append(columns, bot.Column{Name: "tvdb_id", Kind: parquet.Int32})
	}
	idx := index{imdb: map[uint32]bool{}, tvdb: map[uint32]bool{}, failed: map[uint32]bool{}}
	rows, err := bot.ScanParquet(data, columns, func(v []parquet.Value) error {
		if v[0].IsNull() {
			return nil
		}
		id := v[0].Uint32()
		if !v[1].IsNull() && !v[1].Boolean() && wantIDs[id] {
			idx.failed[id] = true
		}
		if !v[2].IsNull() && wantIMDb[v[2].Uint32()] {
			idx.imdb[v[2].Uint32()] = true
		}
		if hasTVDb && !v[3].IsNull() && wantTVDb[v[3].Uint32()] {
			idx.tvdb[v[3].Uint32()] = true
		}
		return nil
	})
	if err != nil {
		return index{}, fmt.Errorf("read %s: %w", bot.Display(source), err)
	}
	slog.Info("scanned TMDb index", "source", bot.Display(source), "rows", rows, "bytes", len(data), "duration", bot.Since(start))
	return idx, nil
}

type statements struct {
	imdb      []string
	tvdb      []string
	deprecate []string
}

func addStatement(m match, k kind, via string) string {
	return fmt.Sprintf(`<%s> wdt:%s "%d" ; wikidatabots:editSummary "Add %s claim via associated %s" .`, m.item, k.pid, m.tmdbID, k.label, via)
}

func deprecateStatement(c claim, k kind) string {
	return fmt.Sprintf(`<%s> wikibase:rank wikibase:DeprecatedRank ; pq:P2241 wd:Q21441764 ; wikidatabots:editSummary "Deprecate removed TMDB %s ID" .`, c.statement, k.name)
}

func checkRequests(n int) error {
	if n >= maxRequests {
		return fmt.Errorf("too many requests: %d", n)
	}
	return nil
}

// findMatches looks up candidates whose numeric ID is in the index. A
// malformed external ID, such as an IMDb URL, can never match on TMDB, so it
// is logged and skipped rather than sent.
func findMatches(ctx context.Context, tmdb *tmdbClient, k kind, cands []candidate, source string, found map[uint32]bool, wellFormed func(string) bool) ([]match, error) {
	var lookups []candidate
	var malformed []string
	for _, c := range cands {
		switch {
		case !found[c.numericID]:
		case !wellFormed(c.externalID):
			malformed = append(malformed, c.item)
		default:
			lookups = append(lookups, c)
		}
	}
	if len(malformed) > 0 {
		slog.Warn("skipped malformed external IDs", "kind", k.name, "source", source, "count", len(malformed), "items", malformed)
	}
	if err := checkRequests(len(lookups)); err != nil {
		return nil, err
	}
	start := time.Now()
	var matches []match
	for _, c := range lookups {
		id, ok, err := tmdb.find(ctx, c.externalID, source, k.name)
		if err != nil {
			return nil, err
		}
		if ok {
			matches = append(matches, match{item: c.item, tmdbID: id})
		}
	}
	slog.Info("looked up TMDb IDs", "kind", k.name, "source", source, "lookups", len(lookups), "matches", len(matches), "duration", bot.Since(start))
	return matches, nil
}

func process(ctx context.Context, tmdb *tmdbClient, blocklist bot.Blocklist, k kind, source string) (statements, error) {
	var out statements
	imdbID := func(s string) (uint32, bool) { return extractNumericID(k.imdbID, s) }
	var imdbRows [][]string
	for _, q := range k.imdbQueries {
		rows, err := bot.SPARQL(ctx, q, "item", "imdb_id", "tmdb_id")
		if err != nil {
			return out, err
		}
		imdbRows = append(imdbRows, rows...)
	}
	imdbCands, err := candidates(imdbRows, imdbID, blocklist.Skip)
	if err != nil {
		return out, err
	}

	var tvdbCands []candidate
	if k.tvdbQuery != "" {
		rows, err := bot.SPARQL(ctx, k.tvdbQuery, "item", "tvdb_id", "tmdb_id")
		if err != nil {
			return out, err
		}
		tvdbID := func(s string) (uint32, bool) {
			n, ok, err := parseOptionalUint32(s)
			return n, ok && err == nil
		}
		for _, r := range rows {
			if _, _, err := parseOptionalUint32(r[1]); err != nil {
				return out, err
			}
		}
		if tvdbCands, err = candidates(rows, tvdbID, blocklist.Skip); err != nil {
			return out, err
		}
	}

	claimRows, err := bot.SPARQL(ctx, strings.ReplaceAll(notDeprecatedQuery, "P0000", k.pid), "statement", "id")
	if err != nil {
		return out, err
	}
	claims, err := parseClaims(claimRows)
	if err != nil {
		return out, err
	}
	inUse := make(map[uint32]bool, len(claims))
	for _, c := range claims {
		inUse[c.id] = true
	}
	slog.Info("queried Wikidata", "kind", k.name, "imdb_rows", len(imdbRows), "imdb_candidates", len(imdbCands), "tvdb_candidates", len(tvdbCands), "claims", len(claims))

	wantIMDb := make(map[uint32]bool, len(imdbCands))
	for _, c := range imdbCands {
		wantIMDb[c.numericID] = true
	}
	wantTVDb := make(map[uint32]bool, len(tvdbCands))
	for _, c := range tvdbCands {
		wantTVDb[c.numericID] = true
	}
	idx, err := loadIndex(ctx, source, k.tvdbQuery != "", wantIMDb, wantTVDb, inUse)
	if err != nil {
		return out, err
	}

	matches, err := findMatches(ctx, tmdb, k, imdbCands, "imdb_id", idx.imdb, k.imdbExact.MatchString)
	if err != nil {
		return out, err
	}
	for _, m := range unclaimed(matches, inUse) {
		out.imdb = append(out.imdb, addStatement(m, k, "IMDb ID"))
	}

	if k.tvdbQuery != "" {
		matches, err := findMatches(ctx, tmdb, k, tvdbCands, "tvdb_id", idx.tvdb, func(string) bool { return true })
		if err != nil {
			return out, err
		}
		for _, m := range unclaimed(matches, inUse) {
			out.tvdb = append(out.tvdb, addStatement(m, k, "TheTVDB.com series ID"))
		}
	}

	var checks []claim
	for _, c := range claims {
		if idx.failed[c.id] {
			checks = append(checks, c)
		}
	}
	if err := checkRequests(len(checks)); err != nil {
		return out, err
	}
	start := time.Now()
	for _, c := range checks {
		exists, err := tmdb.exists(ctx, k.name, c.id)
		if err == nil && !exists && k.name == "movie" {
			exists, err = tmdb.exists(ctx, "collection", c.id)
		}
		if err != nil {
			return out, err
		}
		if !exists {
			out.deprecate = append(out.deprecate, deprecateStatement(c, k))
		}
	}
	slog.Info("checked failed TMDb IDs", "kind", k.name, "checks", len(checks), "removed", len(out.deprecate), "duration", bot.Since(start))
	return out, nil
}

func run(ctx context.Context, args []string, getenv func(string) string, stdout io.Writer, level *slog.LevelVar) error {
	fs := flag.NewFlagSet("wikidatabots-tmdb", flag.ContinueOnError)
	movieIndex := fs.String("tmdb-movie-index-url", getenv("TMDB_MOVIE_INDEX_URL"), "TMDb movie index parquet URL or path (env TMDB_MOVIE_INDEX_URL)")
	tvIndex := fs.String("tmdb-tv-index-url", getenv("TMDB_TV_INDEX_URL"), "TMDb TV index parquet URL or path (env TMDB_TV_INDEX_URL)")
	personIndex := fs.String("tmdb-person-index-url", getenv("TMDB_PERSON_INDEX_URL"), "TMDb person index parquet URL or path (env TMDB_PERSON_INDEX_URL)")
	apiURL := fs.String("tmdb-api-url", getenv("TMDB_API_URL"), "alternate TMDB API base URL, such as an authenticating proxy (env TMDB_API_URL)")
	var flags bot.Flags
	flags.Register(fs)
	if err := fs.Parse(args); err != nil {
		return err
	}
	if flags.Verbose {
		level.Set(slog.LevelDebug)
	}
	if fs.NArg() > 0 {
		return fmt.Errorf("unexpected arguments: %s", strings.Join(fs.Args(), " "))
	}
	if flags.Limit < 0 {
		return errors.New("-limit must not be negative")
	}
	for _, req := range []struct{ value, env, flag string }{
		{*movieIndex, "TMDB_MOVIE_INDEX_URL", "tmdb-movie-index-url"},
		{*tvIndex, "TMDB_TV_INDEX_URL", "tmdb-tv-index-url"},
		{*personIndex, "TMDB_PERSON_INDEX_URL", "tmdb-person-index-url"},
	} {
		if req.value == "" {
			return fmt.Errorf("%s or -%s is required", req.env, req.flag)
		}
	}
	apiKey := getenv("TMDB_API_KEY")
	if *apiURL == "" && apiKey == "" {
		return errors.New("TMDB_API_URL or TMDB_API_KEY must be set")
	}
	tmdb := newTMDBClient(*apiURL, apiKey)

	start := time.Now()
	slog.Info("starting",
		"tmdb_movie_index", bot.Display(*movieIndex),
		"tmdb_tv_index", bot.Display(*tvIndex),
		"tmdb_person_index", bot.Display(*personIndex),
		"tmdb_api_url", bot.Display(tmdb.baseURL),
		"tmdb_api_key", apiKey != "",
		"limit", flags.Limit,
	)
	if err := tmdb.checkConfiguration(ctx); err != nil {
		return err
	}
	blocklist, err := bot.LoadBlocklist(ctx)
	if err != nil {
		return err
	}

	movies, err := process(ctx, tmdb, blocklist, movie, *movieIndex)
	if err != nil {
		return err
	}
	shows, err := process(ctx, tmdb, blocklist, tv, *tvIndex)
	if err != nil {
		return err
	}
	people, err := process(ctx, tmdb, blocklist, person, *personIndex)
	if err != nil {
		return err
	}

	var all []string
	for _, group := range [][]string{
		movies.imdb, shows.imdb, shows.tvdb, people.imdb,
		movies.deprecate, shows.deprecate, people.deprecate,
	} {
		all = append(all, group...)
	}
	slog.Info("finished", "statements", len(all), "duration", bot.Since(start))
	return bot.WriteStatements(stdout, all, flags.Limit)
}

func main() {
	bot.Main(run)
}

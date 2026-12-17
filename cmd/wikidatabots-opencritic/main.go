package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"io"
	"log/slog"
	"math"
	"strconv"
	"strings"
	"time"

	"github.com/josh/wikidatabots/internal/bot"
	"github.com/parquet-go/parquet-go"
)

const numReviewsThreshold = 10

const (
	topCriticScore     = "Q114712322"
	percentRecommended = "Q119576498"
)

const query = `
SELECT ?item ?opencritic_id ?statement
      ?review_score ?point_in_time ?number_of_reviews WHERE {
  ?item wdt:P2864 ?opencritic_id.
  FILTER(xsd:integer(?opencritic_id))

  OPTIONAL {
    ?item p:P444 ?statement.

    ?statement wikibase:rank ?rank.
    FILTER(?rank != wikibase:DeprecatedRank)

    ?statement ps:P444 ?review_score.
    ?statement pq:P447 wd:Q21039459.

    ?statement pq:P459 ?determination_method.
    OPTIONAL { ?statement pq:P585 ?point_in_time. }
    OPTIONAL { ?statement pq:P7887 ?number_of_reviews. }
  }
}
`

const addTemplate = `
<%s> p:P444 [
  ps:P444 "%s";
  pqe:P447 wd:Q21039459;
  pqe:P459 wd:%s;
  pqe:P585 "%s"^^xsd:date;
  pqve:P7887 [
    rdf:type wikibase:QuantityValue;
    wikibase:quantityAmount "%d"^^xsd:decimal;
    wikibase:quantityUnit wd:Q80698083
  ];
  prov:wasOnlyDerivedFrom [
    pr:P248 wd:Q21039459;
    pr:P2864 "%d";
    pr:P813 "%s"^^xsd:date
  ];
  wikidatabots:editSummary "Add OpenCritic review score"
].
`

const updateTemplate = `
<%s>
  ps:P444 "%s";
  pqe:P447 wd:Q21039459;
  pqe:P459 wd:%s;
  pqe:P585 "%s"^^xsd:date;
  pqve:P7887 [
    rdf:type wikibase:QuantityValue;
    wikibase:quantityAmount "%d"^^xsd:decimal;
    wikibase:quantityUnit wd:Q80698083
  ];
  prov:wasOnlyDerivedFrom [
    pr:P248 wd:Q21039459;
    pr:P2864 "%d";
    pr:P813 "%s"^^xsd:date
  ];
  wikidatabots:editSummary "Update OpenCritic review score".
`

type wdScore struct {
	item            string
	statement       string
	reviewScore     string
	opencriticID    uint32
	numberOfReviews uint16
	hasNumber       bool
}

// wdScores parses the query rows and drops every item with more than one
// row.
func wdScores(rows [][]string) ([]wdScore, error) {
	type parsed struct {
		item, statement, reviewScore string
		opencriticID                 uint32
		hasID                        bool
		reviews                      float64
		hasReviews                   bool
	}
	all := make([]parsed, 0, len(rows))
	counts := map[string]int{}
	for _, r := range rows {
		p := parsed{item: r[0], statement: r[2], reviewScore: r[3]}
		if r[1] != "" {
			n, err := strconv.ParseUint(r[1], 10, 32)
			if err != nil {
				return nil, fmt.Errorf("invalid OpenCritic ID %q", r[1])
			}
			p.opencriticID, p.hasID = uint32(n), true
		}
		if r[5] != "" {
			f, err := strconv.ParseFloat(r[5], 64)
			if err != nil {
				return nil, fmt.Errorf("invalid number of reviews %q", r[5])
			}
			p.reviews, p.hasReviews = f, true
		}
		counts[p.item]++
		all = append(all, p)
	}
	var scores []wdScore
	for _, p := range all {
		if counts[p.item] != 1 || !p.hasID {
			continue
		}
		s := wdScore{item: p.item, statement: p.statement, reviewScore: p.reviewScore, opencriticID: p.opencriticID}
		if p.hasReviews {
			if math.IsNaN(p.reviews) || p.reviews <= -1 || p.reviews >= 65536 {
				return nil, fmt.Errorf("number of reviews %v out of range", p.reviews)
			}
			s.numberOfReviews, s.hasNumber = uint16(p.reviews), true
		}
		scores = append(scores, s)
	}
	return scores, nil
}

type game struct {
	topCriticScore     *float32
	percentRecommended *float32
	numReviews         *uint16
	latestReviewDate   *int32
	retrievedAt        *int64
}

func loadIndex(ctx context.Context, source string) (map[uint32]game, error) {
	start := time.Now()
	data, err := bot.ReadSource(ctx, source)
	if err != nil {
		return nil, err
	}
	games := map[uint32]game{}
	rows, err := bot.ScanParquet(data, []bot.Column{
		{Name: "id", Kind: parquet.Int32},
		{Name: "top_critic_score", Kind: parquet.Float},
		{Name: "percent_recommended", Kind: parquet.Float},
		{Name: "num_reviews", Kind: parquet.Int32},
		{Name: "latest_review_date", Kind: parquet.Int32},
		{Name: "retrieved_at", Kind: parquet.Int64},
	}, func(v []parquet.Value) error {
		if v[0].IsNull() {
			return nil
		}
		var g game
		if !v[1].IsNull() {
			g.topCriticScore = new(v[1].Float())
		}
		if !v[2].IsNull() {
			g.percentRecommended = new(v[2].Float())
		}
		if !v[3].IsNull() {
			g.numReviews = new(uint16(v[3].Uint32()))
		}
		if !v[4].IsNull() {
			g.latestReviewDate = new(v[4].Int32())
		}
		if !v[5].IsNull() {
			g.retrievedAt = new(v[5].Int64())
		}
		games[v[0].Uint32()] = g
		return nil
	})
	if err != nil {
		return nil, fmt.Errorf("read %s: %w", bot.Display(source), err)
	}
	slog.Info("scanned OpenCritic index", "source", bot.Display(source), "rows", rows, "bytes", len(data), "duration", bot.Since(start))
	return games, nil
}

// roundScore rounds half to even, as polars does, and fails outside uint8.
func roundScore(f float32) (uint8, error) {
	r := math.RoundToEven(float64(f))
	if math.IsNaN(r) || r < 0 || r > math.MaxUint8 {
		return 0, fmt.Errorf("score %v out of range", f)
	}
	return uint8(r), nil
}

func dateString(days int32) string {
	return time.Unix(int64(days)*86400, 0).UTC().Format(time.DateOnly)
}

func millisDateString(ms int64) string {
	return time.UnixMilli(ms).UTC().Format(time.DateOnly)
}

type method struct {
	qid   string
	score func(game) (string, bool, error)
}

var methods = []method{
	{
		qid: topCriticScore,
		score: func(g game) (string, bool, error) {
			if g.topCriticScore == nil {
				return "", false, nil
			}
			n, err := roundScore(*g.topCriticScore)
			return fmt.Sprintf("%d/100", n), true, err
		},
	},
	{
		qid: percentRecommended,
		score: func(g game) (string, bool, error) {
			if g.percentRecommended == nil || *g.percentRecommended <= 0 {
				return "", false, nil
			}
			n, err := roundScore(*g.percentRecommended)
			return fmt.Sprintf("%d%%", n), true, err
		},
	},
}

func reviewStatements(m method, scores []wdScore, games map[uint32]game, skip func(string) bool) ([]string, error) {
	var out []string
	for _, s := range scores {
		g, ok := games[s.opencriticID]
		if !ok || skip(strings.Replace(s.item, "http://www.wikidata.org/entity/", "", 1)) {
			continue
		}
		if g.latestReviewDate == nil || g.retrievedAt == nil || g.numReviews == nil || *g.numReviews == 0 {
			continue
		}
		score, ok, err := m.score(g)
		if err != nil {
			return nil, err
		}
		if !ok {
			continue
		}
		changed := s.reviewScore == "" || !s.hasNumber || s.reviewScore != score ||
			uint32(s.numberOfReviews)+numReviewsThreshold < uint32(*g.numReviews)
		if !changed {
			continue
		}
		latest, retrieved := dateString(*g.latestReviewDate), millisDateString(*g.retrievedAt)
		if s.statement == "" {
			out = append(out, fmt.Sprintf(addTemplate, s.item, score, m.qid, latest, *g.numReviews, s.opencriticID, retrieved))
		} else {
			out = append(out, fmt.Sprintf(updateTemplate, s.statement, score, m.qid, latest, *g.numReviews, s.opencriticID, retrieved))
		}
	}
	return out, nil
}

func run(ctx context.Context, args []string, getenv func(string) string, stdout io.Writer, level *slog.LevelVar) error {
	fs := flag.NewFlagSet("wikidatabots-opencritic", flag.ContinueOnError)
	indexSource := fs.String("opencritic-index-url", getenv("OPENCRITIC_INDEX_URL"), "OpenCritic index parquet URL or path (env OPENCRITIC_INDEX_URL)")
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
	if *indexSource == "" {
		return errors.New("OPENCRITIC_INDEX_URL or -opencritic-index-url is required")
	}

	start := time.Now()
	slog.Info("starting", "opencritic_index", bot.Display(*indexSource), "limit", flags.Limit)
	blocklist, err := bot.LoadBlocklist(ctx)
	if err != nil {
		return err
	}
	scores := make([][]wdScore, len(methods))
	for i, m := range methods {
		rows, err := bot.SPARQL(ctx, strings.ReplaceAll(query, "?determination_method", "wd:"+m.qid),
			"item", "opencritic_id", "statement", "review_score", "point_in_time", "number_of_reviews")
		if err != nil {
			return err
		}
		if scores[i], err = wdScores(rows); err != nil {
			return err
		}
		slog.Info("queried Wikidata", "determination_method", m.qid, "rows", len(rows), "items", len(scores[i]))
	}
	games, err := loadIndex(ctx, *indexSource)
	if err != nil {
		return err
	}

	var all []string
	for i, m := range methods {
		statements, err := reviewStatements(m, scores[i], games, blocklist.Skip)
		if err != nil {
			return err
		}
		slog.Info("compared review scores", "determination_method", m.qid, "statements", len(statements))
		all = append(all, statements...)
	}
	slog.Info("finished", "statements", len(all), "duration", bot.Since(start))
	return bot.WriteStatements(stdout, all, flags.Limit)
}

func main() {
	bot.Main(run)
}

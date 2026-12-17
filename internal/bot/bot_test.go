package bot

import (
	"bytes"
	"slices"
	"strings"
	"testing"

	"github.com/parquet-go/parquet-go"
)

func TestWriteStatements(t *testing.T) {
	var buf bytes.Buffer
	if err := WriteStatements(&buf, []string{"a", "b", "c"}, 3); err != nil {
		t.Fatal(err)
	}
	if got := buf.String(); got != "a\nb\nc\n" {
		t.Errorf("got %q", got)
	}

	all := []string{"0", "1", "2", "3", "4", "5", "6", "7", "8", "9"}
	buf.Reset()
	if err := WriteStatements(&buf, all, 4); err != nil {
		t.Fatal(err)
	}
	lines := strings.Fields(buf.String())
	if len(lines) != 4 {
		t.Fatalf("got %d lines, want 4", len(lines))
	}
	if !slices.IsSorted(lines) {
		t.Errorf("sample %v is not in original order", lines)
	}
	for _, l := range lines {
		if !slices.Contains(all, l) {
			t.Errorf("unexpected line %q", l)
		}
	}
}

func TestDisplay(t *testing.T) {
	for in, want := range map[string]string{
		"https://user:pass@example.com/a/b.parquet?X-Amz-Signature=abc": "https://example.com/a/b.parquet",
		"/tmp/tmdb-movie.parquet": "/tmp/tmdb-movie.parquet",
	} {
		if got := Display(in); got != want {
			t.Errorf("Display(%q) = %q, want %q", in, got, want)
		}
	}
}

func TestRedact(t *testing.T) {
	got := redact("https://api.example.com/3/find/tt1?external_source=imdb_id&api_key=secret")
	if strings.Contains(got, "secret") || !strings.Contains(got, "external_source=imdb_id") {
		t.Errorf("redact = %q", got)
	}
}

func TestBlocklistSkip(t *testing.T) {
	b := Blocklist{"Q42": true}
	for s, want := range map[string]bool{
		"http://www.wikidata.org/entity/Q42":  true,
		"http://www.wikidata.org/entity/Q420": false,
		"Q42":                                 true,
		"Q1":                                  false,
		"http://www.wikidata.org/entity/":     true,
	} {
		if got := b.Skip(s); got != want {
			t.Errorf("Skip(%q) = %v, want %v", s, got, want)
		}
	}
}

type testRow struct {
	ID    uint32   `parquet:"id"`
	Score *float32 `parquet:"score,optional"`
	Flag  *bool    `parquet:"flag,optional"`
}

func TestScanParquet(t *testing.T) {
	var buf bytes.Buffer
	w := parquet.NewGenericWriter[testRow](&buf, parquet.MaxRowsPerRowGroup(2))
	rows := []testRow{
		{ID: 1, Score: new(float32(1.5)), Flag: new(true)},
		{ID: 2},
		{ID: 3_000_000_000, Score: new(float32(-2)), Flag: new(false)},
		{ID: 4, Flag: new(true)},
		{ID: 5, Score: new(float32(9))},
	}
	if _, err := w.Write(rows); err != nil {
		t.Fatal(err)
	}
	if err := w.Close(); err != nil {
		t.Fatal(err)
	}
	data := buf.Bytes()

	var got []testRow
	n, err := ScanParquet(data, []Column{{"flag", parquet.Boolean}, {"id", parquet.Int32}, {"score", parquet.Float}}, func(v []parquet.Value) error {
		r := testRow{ID: v[1].Uint32()}
		if !v[2].IsNull() {
			r.Score = new(v[2].Float())
		}
		if !v[0].IsNull() {
			r.Flag = new(v[0].Boolean())
		}
		got = append(got, r)
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	if n != len(rows) || len(got) != len(rows) {
		t.Fatalf("scanned %d rows, got %d, want %d", n, len(got), len(rows))
	}
	for i := range rows {
		want, g := rows[i], got[i]
		if g.ID != want.ID || (g.Score == nil) != (want.Score == nil) || (g.Flag == nil) != (want.Flag == nil) ||
			(g.Score != nil && *g.Score != *want.Score) || (g.Flag != nil && *g.Flag != *want.Flag) {
			t.Errorf("row %d: got %+v, want %+v", i, g, want)
		}
	}

	if _, err := ScanParquet(data, []Column{{"missing", parquet.Int32}}, nil); err == nil || !strings.Contains(err.Error(), "no missing column") {
		t.Errorf("missing column: err = %v", err)
	}
	if _, err := ScanParquet(data, []Column{{"score", parquet.Int32}}, nil); err == nil || !strings.Contains(err.Error(), "score column is FLOAT") {
		t.Errorf("wrong kind: err = %v", err)
	}
}

func TestSPARQL(t *testing.T) {
	rows, err := SPARQL(t.Context(), `
		SELECT ?item ?itemLabel WHERE {
		  ?item wdt:P31 wd:Q146.
		  SERVICE wikibase:label { bd:serviceParam wikibase:language "[AUTO_LANGUAGE],en". }
		}
		LIMIT 10
	`, "item", "itemLabel")
	if err != nil {
		t.Fatal(err)
	}
	if len(rows) != 10 {
		t.Fatalf("got %d rows, want 10", len(rows))
	}
	for _, r := range rows {
		if !strings.HasPrefix(r[0], "http://www.wikidata.org/entity/Q") {
			t.Errorf("unexpected item %q", r[0])
		}
	}
	if _, err := SPARQL(t.Context(), "SELECT ?item WHERE { BIND(wd:Q42 AS ?item) }", "other"); err == nil {
		t.Error("expected error for a missing column")
	}
}

func TestLoadBlocklist(t *testing.T) {
	b, err := LoadBlocklist(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	if len(b) == 0 {
		t.Fatal("empty blocklist")
	}
	for qid := range b {
		if !b.Skip("http://www.wikidata.org/entity/" + qid) {
			t.Errorf("%s not skipped", qid)
		}
		break
	}
}

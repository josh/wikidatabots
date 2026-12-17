package bot

import (
	"bytes"
	"context"
	"encoding/csv"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"math/rand/v2"
	"net/http"
	"net/url"
	"regexp"
	"time"
)

const (
	sparqlURL      = "https://query.wikidata.org/sparql"
	sparqlAttempts = 30
	sparqlMaxDelay = 120 * time.Second
	sparqlIdle     = 90 * time.Second

	blocklistPageID = "103442925"
)

var qidRE = regexp.MustCompile(`Q[0-9]+`)

// SPARQL runs query on the Wikidata Query Service and returns the values of
// columns for each result row, with "" for unbound values. It makes up to 30
// attempts, waiting a random time under an exponential cap of up to 2m.
func SPARQL(ctx context.Context, query string, columns ...string) ([][]string, error) {
	slog.Debug("sparql query", "query", query)
	var body []byte
	for attempt := 1; ; attempt++ {
		start := time.Now()
		resp, err := fetchOnce(ctx, http.MethodPost, sparqlURL, url.Values{"query": {query}}, "text/csv", sparqlIdle)
		switch {
		case err != nil:
			err = fmt.Errorf("POST %s: %w", sparqlURL, err)
		case bytes.Contains(resp.Body, []byte("java.util.concurrent.TimeoutException")):
			err = fmt.Errorf("POST %s: query timed out", sparqlURL)
		case resp.Status < 200 || resp.Status > 299:
			err = &StatusError{Method: http.MethodPost, URL: sparqlURL, Status: resp.Status}
		}
		duration := Since(start)
		if err == nil {
			body = resp.Body
			switch {
			case duration > 45*time.Second:
				slog.Warn("slow sparql query", "duration", duration)
			case duration > 5*time.Second:
				slog.Info("sparql query", "duration", duration)
			}
			break
		}
		if attempt == sparqlAttempts || ctx.Err() != nil {
			return nil, err
		}
		delay := rand.N(min(sparqlMaxDelay, time.Second<<(attempt-1)))
		slog.Warn("retrying sparql query", "attempt", attempt, "delay", delay.Round(time.Millisecond), "duration", duration, "err", err)
		if err := sleep(ctx, delay); err != nil {
			return nil, err
		}
	}

	r := csv.NewReader(bytes.NewReader(body))
	header, err := r.Read()
	if err != nil {
		return nil, fmt.Errorf("sparql results: %w", err)
	}
	index := make([]int, len(columns))
	for i, name := range columns {
		index[i] = -1
		for j, h := range header {
			if h == name {
				index[i] = j
			}
		}
		if index[i] < 0 {
			return nil, fmt.Errorf("sparql results have no %s column", name)
		}
	}
	var rows [][]string
	for {
		record, err := r.Read()
		if errors.Is(err, io.EOF) {
			break
		}
		if err != nil {
			return nil, fmt.Errorf("sparql results: %w", err)
		}
		row := make([]string, len(columns))
		for i, j := range index {
			row[i] = record[j]
		}
		rows = append(rows, row)
	}
	return rows, nil
}

// Blocklist holds the items listed on User:Josh404Bot/Blocklist.
type Blocklist map[string]bool

func LoadBlocklist(ctx context.Context) (Blocklist, error) {
	u := "https://www.wikidata.org/w/api.php?" + url.Values{
		"action":      {"query"},
		"format":      {"json"},
		"pageids":     {blocklistPageID},
		"prop":        {"extracts"},
		"explaintext": {"1"},
	}.Encode()
	resp, err := Get(ctx, u, http.StatusOK)
	if err != nil {
		return nil, err
	}
	var v struct {
		Query struct {
			Pages map[string]struct {
				Extract string `json:"extract"`
			} `json:"pages"`
		} `json:"query"`
	}
	if err := json.Unmarshal(resp.Body, &v); err != nil {
		return nil, fmt.Errorf("parse blocklist: %w", err)
	}
	b := Blocklist{}
	for _, qid := range qidRE.FindAllString(v.Query.Pages[blocklistPageID].Extract, -1) {
		b[qid] = true
	}
	if len(b) == 0 {
		return nil, errors.New("blocklist has no items")
	}
	slog.Info("loaded blocklist", "items", len(b))
	return b, nil
}

// Skip reports whether s names a blocked item. It also reports true when s
// names no item at all.
func (b Blocklist) Skip(s string) bool {
	qid := qidRE.FindString(s)
	return qid == "" || b[qid]
}

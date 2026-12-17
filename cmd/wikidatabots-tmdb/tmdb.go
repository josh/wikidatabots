package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/url"
	"strconv"
	"strings"

	"github.com/josh/wikidatabots/internal/bot"
)

const defaultTMDBURL = "https://api.themoviedb.org"

type tmdbClient struct {
	baseURL string
	apiKey  string
}

func newTMDBClient(baseURL, apiKey string) *tmdbClient {
	if baseURL == "" {
		baseURL = defaultTMDBURL
	}
	return &tmdbClient{baseURL: strings.TrimRight(baseURL, "/"), apiKey: apiKey}
}

func (c *tmdbClient) get(ctx context.Context, path string, query url.Values, okStatuses ...int) (*bot.Response, error) {
	if c.apiKey != "" {
		if query == nil {
			query = url.Values{}
		}
		query.Set("api_key", c.apiKey)
	}
	u := c.baseURL + path
	if len(query) > 0 {
		u += "?" + query.Encode()
	}
	return bot.Get(ctx, u, okStatuses...)
}

// checkConfiguration fails unless the API answers. Without it, a wrong base
// URL would answer 404 for every ID and read as removed IDs.
func (c *tmdbClient) checkConfiguration(ctx context.Context) error {
	_, err := c.get(ctx, "/3/configuration", nil, http.StatusOK)
	return err
}

// find returns the TMDb ID of the first result of kind for an external ID.
func (c *tmdbClient) find(ctx context.Context, externalID, source, kind string) (uint32, bool, error) {
	resp, err := c.get(ctx, "/3/find/"+url.PathEscape(externalID), url.Values{"external_source": {source}}, http.StatusOK, http.StatusNotFound)
	if err != nil {
		return 0, false, err
	}
	if resp.Status == http.StatusNotFound {
		return 0, false, nil
	}
	var results map[string]json.RawMessage
	if err := json.Unmarshal(resp.Body, &results); err != nil {
		return 0, false, fmt.Errorf("find %s: %w", externalID, err)
	}
	var matches []struct {
		ID *uint32 `json:"id"`
	}
	if raw, ok := results[kind+"_results"]; ok {
		if err := json.Unmarshal(raw, &matches); err != nil {
			return 0, false, fmt.Errorf("find %s: %w", externalID, err)
		}
	}
	if len(matches) == 0 || matches[0].ID == nil {
		return 0, false, nil
	}
	return *matches[0].ID, true, nil
}

// exists reports whether kind/id answers 200 rather than 404.
func (c *tmdbClient) exists(ctx context.Context, kind string, id uint32) (bool, error) {
	resp, err := c.get(ctx, "/3/"+kind+"/"+strconv.FormatUint(uint64(id), 10), nil, http.StatusOK, http.StatusNotFound)
	if err != nil {
		return false, err
	}
	if resp.Status == http.StatusNotFound {
		return false, nil
	}
	var v struct {
		ID *uint32 `json:"id"`
	}
	if err := json.Unmarshal(resp.Body, &v); err != nil {
		return false, fmt.Errorf("%s %d: %w", kind, id, err)
	}
	if v.ID == nil {
		return false, errors.New(kind + " " + strconv.FormatUint(uint64(id), 10) + ": response has no id")
	}
	return true, nil
}

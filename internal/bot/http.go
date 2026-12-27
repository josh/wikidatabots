package bot

import (
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"net/url"
	"os"
	"slices"
	"strconv"
	"strings"
	"sync/atomic"
	"time"
)

const (
	getAttempts = 3
	getMaxTime  = 300 * time.Second
	getIdle     = 10 * time.Second
)

var client = &http.Client{
	CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse },
}

type Response struct {
	Status int
	Header http.Header
	Body   []byte
}

type StatusError struct {
	Method string
	URL    string
	Status int
}

func (e *StatusError) Error() string {
	return fmt.Sprintf("%s %s: HTTP %d", e.Method, e.URL, e.Status)
}

type idleReader struct {
	r     io.Reader
	timer *time.Timer
	idle  time.Duration
}

func (r idleReader) Read(p []byte) (int, error) {
	n, err := r.r.Read(p)
	if n > 0 {
		r.timer.Reset(r.idle)
	}
	return n, err
}

// fetchOnce sends one request and reads the whole response. It gives up when
// the server sends nothing for idle, while it connects or while it streams
// the body. Errors never include the URL, which may hold an API key.
func fetchOnce(ctx context.Context, method, rawURL string, form url.Values, accept string, idle time.Duration) (*Response, error) {
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	var stalled atomic.Bool
	timer := time.AfterFunc(idle, func() {
		stalled.Store(true)
		cancel()
	})
	defer timer.Stop()

	var body io.Reader
	if form != nil {
		body = strings.NewReader(form.Encode())
	}
	req, err := http.NewRequestWithContext(ctx, method, rawURL, body)
	if err != nil {
		return nil, errors.New("invalid request")
	}
	req.Header.Set("User-Agent", UserAgent)
	if form != nil {
		req.Header.Set("Content-Type", "application/x-www-form-urlencoded")
	}
	if accept != "" {
		req.Header.Set("Accept", accept)
	}

	resp, err := client.Do(req)
	if err == nil {
		defer resp.Body.Close()
		var data []byte
		data, err = io.ReadAll(idleReader{resp.Body, timer, idle})
		if err == nil {
			return &Response{Status: resp.StatusCode, Header: resp.Header, Body: data}, nil
		}
	}
	if stalled.Load() {
		return nil, fmt.Errorf("no data for %s", idle)
	}
	if ue, ok := errors.AsType[*url.Error](err); ok {
		err = ue.Err
	}
	return nil, err
}

func redact(rawURL string) string {
	u, err := url.Parse(rawURL)
	if err != nil {
		return "(invalid URL)"
	}
	q := u.Query()
	if q.Has("api_key") {
		q.Del("api_key")
		u.RawQuery = q.Encode()
	}
	u.User = nil
	return u.String()
}

func retryAfter(h http.Header) time.Duration {
	s, err := strconv.ParseFloat(h.Get("Retry-After"), 64)
	if err != nil || s <= 0 {
		return 0
	}
	return time.Duration(s * float64(time.Second))
}

func sleep(ctx context.Context, d time.Duration) error {
	t := time.NewTimer(d)
	defer t.Stop()
	select {
	case <-t.C:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

// Get fetches rawURL, accepting only okStatuses. It makes up to three
// attempts within five minutes, waiting 1s then 2s, or for 429 and 503 at
// least 30s then 60s, or Retry-After when longer.
func Get(ctx context.Context, rawURL string, okStatuses ...int) (*Response, error) {
	display := redact(rawURL)
	start := time.Now()
	for attempt := 1; ; attempt++ {
		t := time.Now()
		resp, err := fetchOnce(ctx, http.MethodGet, rawURL, nil, "", getIdle)
		status := 0
		if err != nil {
			err = fmt.Errorf("GET %s: %w", display, err)
		} else {
			status = resp.Status
			if !slices.Contains(okStatuses, status) {
				err = &StatusError{Method: http.MethodGet, URL: display, Status: status}
			}
		}
		slog.Debug("http request", "url", display, "attempt", attempt, "status", status, "duration", Since(t))
		if err == nil {
			return resp, nil
		}
		if attempt == getAttempts || ctx.Err() != nil {
			return nil, err
		}
		delay := time.Second << (attempt - 1)
		if status == http.StatusTooManyRequests || status == http.StatusServiceUnavailable {
			delay = max(30*time.Second<<(attempt-1), retryAfter(resp.Header))
		}
		remaining := getMaxTime - time.Since(start)
		if remaining <= 0 {
			return nil, err
		}
		delay = min(delay, remaining)
		slog.Warn("retrying http request", "url", display, "attempt", attempt, "delay", delay, "err", err)
		if err := sleep(ctx, delay); err != nil {
			return nil, err
		}
	}
}

func isURL(source string) bool {
	u, err := url.Parse(source)
	return err == nil && (strings.EqualFold(u.Scheme, "http") || strings.EqualFold(u.Scheme, "https"))
}

// ReadSource reads an http(s) URL or a local file path.
func ReadSource(ctx context.Context, source string) ([]byte, error) {
	if !isURL(source) {
		return os.ReadFile(source)
	}
	resp, err := Get(ctx, source, http.StatusOK)
	if err != nil {
		return nil, err
	}
	return resp.Body, nil
}

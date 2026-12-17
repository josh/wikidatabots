package bot

import (
	"bufio"
	"context"
	"errors"
	"flag"
	"io"
	"log/slog"
	"math/rand/v2"
	"net/url"
	"os"
	"os/signal"
	"slices"
	"syscall"
	"time"
)

const UserAgent = "Josh404Bot/1.0 (User:Josh404Bot) wikidatabots"

type RunFunc func(ctx context.Context, args []string, getenv func(string) string, stdout io.Writer, level *slog.LevelVar) error

func Main(run RunFunc) {
	level := new(slog.LevelVar)
	slog.SetDefault(slog.New(slog.NewTextHandler(os.Stderr, &slog.HandlerOptions{Level: level})))
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	err := run(ctx, os.Args[1:], os.Getenv, os.Stdout, level)
	stop()
	if errors.Is(err, flag.ErrHelp) {
		return
	}
	if err != nil {
		slog.Error("run failed", "err", err)
		os.Exit(1)
	}
}

type Flags struct {
	Limit   int
	Verbose bool
}

func (f *Flags) Register(fs *flag.FlagSet) {
	fs.IntVar(&f.Limit, "limit", 250, "maximum statements to print; a random sample is printed when there are more")
	fs.BoolVar(&f.Verbose, "v", false, "enable verbose logging")
}

func Since(start time.Time) time.Duration {
	return time.Since(start).Round(time.Millisecond)
}

// Display returns source without credentials or query parameters, for logs.
func Display(source string) string {
	if !isURL(source) {
		return source
	}
	u, err := url.Parse(source)
	if err != nil {
		return source
	}
	u.User = nil
	u.RawQuery = ""
	u.Fragment = ""
	return u.String()
}

// WriteStatements prints each statement on its own line. Over limit, it
// prints a random sample of limit statements in their original order.
func WriteStatements(w io.Writer, statements []string, limit int) error {
	if len(statements) > limit {
		slog.Warn("rdf statements exceeded limit", "total", len(statements), "limit", limit)
		keep := rand.Perm(len(statements))[:limit]
		slices.Sort(keep)
		sample := make([]string, 0, limit)
		for _, i := range keep {
			sample = append(sample, statements[i])
		}
		statements = sample
	}
	bw := bufio.NewWriter(w)
	for _, s := range statements {
		bw.WriteString(s)
		bw.WriteByte('\n')
	}
	return bw.Flush()
}

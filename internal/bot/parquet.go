package bot

import (
	"bytes"
	"errors"
	"fmt"
	"io"

	"github.com/parquet-go/parquet-go"
)

// Column names a flat parquet column and the physical type it must have.
type Column struct {
	Name string
	Kind parquet.Kind
}

// ScanParquet calls fn once per row with the values of columns, in order.
// Missing values are null. The slice passed to fn is reused between calls.
func ScanParquet(data []byte, columns []Column, fn func([]parquet.Value) error) (int, error) {
	f, err := parquet.OpenFile(bytes.NewReader(data), int64(len(data)))
	if err != nil {
		return 0, err
	}
	index := make([]int, len(columns))
	for i, c := range columns {
		leaf, ok := f.Schema().Lookup(c.Name)
		if !ok {
			return 0, fmt.Errorf("no %s column", c.Name)
		}
		if leaf.MaxRepetitionLevel > 0 {
			return 0, fmt.Errorf("%s column is repeated", c.Name)
		}
		if kind := leaf.Node.Type().Kind(); kind != c.Kind {
			return 0, fmt.Errorf("%s column is %s, want %s", c.Name, kind, c.Kind)
		}
		index[i] = leaf.ColumnIndex
	}

	rows := 0
	row := make([]parquet.Value, len(columns))
	values := make([][]parquet.Value, len(columns))
	for _, rg := range f.RowGroups() {
		n := int(rg.NumRows())
		for i, ci := range index {
			values[i], err = readColumnChunk(rg.ColumnChunks()[ci], values[i][:0])
			if err != nil {
				return rows, fmt.Errorf("%s column: %w", columns[i].Name, err)
			}
			if len(values[i]) != n {
				return rows, fmt.Errorf("%s column has %d values for %d rows", columns[i].Name, len(values[i]), n)
			}
		}
		for r := range n {
			for i := range columns {
				row[i] = values[i][r]
			}
			if err := fn(row); err != nil {
				return rows, err
			}
			rows++
		}
	}
	return rows, nil
}

func readColumnChunk(chunk parquet.ColumnChunk, values []parquet.Value) ([]parquet.Value, error) {
	pages := chunk.Pages()
	defer pages.Close()
	for {
		page, err := pages.ReadPage()
		if errors.Is(err, io.EOF) {
			return values, nil
		}
		if err != nil {
			return nil, err
		}
		start := len(values)
		values = append(values, make([]parquet.Value, page.NumValues())...)
		r := page.Values()
		n := start
		for n < len(values) {
			k, err := r.ReadValues(values[n:])
			n += k
			if errors.Is(err, io.EOF) || (k == 0 && err == nil) {
				break
			}
			if err != nil {
				return nil, err
			}
		}
		values = values[:n]
	}
}

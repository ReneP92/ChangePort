package sink

import (
	"bytes"
	"compress/gzip"
	"encoding/csv"
	"math/rand/v2"
	"slices"
	"strconv"
	"testing"
)

func TestABatchsFilesHoldEveryValueInOrder(t *testing.T) {
	const rows, size = 20_000, 64 << 10
	values := [][]string{make([]string, rows), make([]string, rows)}
	raw := 0
	for row := range rows {
		values[0][row] = strconv.FormatUint(rand.Uint64(), 16) + " the same words again"
		values[1][row] = []string{"", `\N`, "two\nlines", `a "quote", and a comma`, "ü 🙂"}[row%5]
		raw += len(values[0][row]) + len(values[1][row])
	}
	var records [][]string
	files, compressed := 0, 0
	err := eachBatchFile(values, rows, size, func(file *bytes.Buffer) error {
		files, compressed = files+1, compressed+file.Len()
		if file.Len() > 2*size {
			t.Errorf("a file takes %d bytes, want about %d", file.Len(), size)
		}
		uncompressed, err := gzip.NewReader(file)
		if err != nil {
			return err
		}
		more, err := csv.NewReader(uncompressed).ReadAll()
		records = append(records, more...)
		return err
	})
	if err != nil {
		t.Fatal(err)
	}
	if files < 2 || compressed >= raw {
		t.Errorf("%d files take %d bytes, want several, smaller than the values' %d", files, compressed, raw)
	}
	if len(records) != rows {
		t.Fatalf("the files hold %d rows, want %d", len(records), rows)
	}
	for row, record := range records {
		if want := []string{values[0][row], values[1][row]}; !slices.Equal(record, want) {
			t.Fatalf("row %d is %q, want %q", row, record, want)
		}
	}
}

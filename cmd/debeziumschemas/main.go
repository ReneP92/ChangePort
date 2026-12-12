// Command debeziumschemas compares the schemas two Kafka Connect images
// wrote a source topic's row with, as hack/debezium-upgrade-test.sh saves
// each (internal/cdc/schemachange). It prints what changed in plain words,
// for customers, and fails unless consumers on either image's schemas read
// the other's messages as they were meant.
//
// Usage:
//
//	go run ./cmd/debeziumschemas -before dir -after dir
package main

import (
	"errors"
	"flag"
	"fmt"
	"io"
	"os"

	"github.com/ReneP92/changeport/internal/cdc/schemachange"
)

func main() {
	if err := run(os.Args[1:], os.Stdout, os.Stderr); err != nil {
		if !errors.Is(err, flag.ErrHelp) {
			fmt.Fprintln(os.Stderr, "error:", err)
		}
		os.Exit(1)
	}
}

func run(args []string, stdout, stderr io.Writer) error {
	fs := flag.NewFlagSet("debeziumschemas", flag.ContinueOnError)
	fs.SetOutput(stderr)
	beforeDir := fs.String("before", "", "the schemas the image before the upgrade wrote, as saved")
	afterDir := fs.String("after", "", "the schemas the image after the upgrade wrote, as saved")
	if err := fs.Parse(args); err != nil {
		return err
	}
	if *beforeDir == "" || *afterDir == "" {
		return errors.New("give -before and -after")
	}
	before, err := schemachange.ParseSaved(*beforeDir)
	if err != nil {
		return fmt.Errorf("%s: %w", *beforeDir, err)
	}
	after, err := schemachange.ParseSaved(*afterDir)
	if err != nil {
		return fmt.Errorf("%s: %w", *afterDir, err)
	}
	notes, err := schemachange.CompareUpgrade(before, after)
	for _, note := range notes {
		fmt.Fprintln(stdout, note)
	}
	if err != nil {
		return err
	}
	if len(notes) == 0 {
		_, err = fmt.Fprintln(stdout, "The upgrade changes nothing in the schemas of the messages.")
	}
	return err
}

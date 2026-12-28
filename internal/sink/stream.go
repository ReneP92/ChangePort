package sink

import (
	"context"
	"log/slog"
	"slices"
	"time"

	"github.com/ReneP92/changeport/internal/cdc"
)

// stream runs a streaming destination's tables (docs/snowflake.md,
// Streaming): it asks Kafka every second where their topics end, and starts
// the tables its schedule says. What it calls are fields, so that its tests
// need neither Kafka nor Snowflake.
type stream struct {
	every time.Duration
	// latest is the destination as it is now, and whether it still streams
	// as it did; wake says that it changed.
	latest func() (Destination, bool)
	wake   <-chan struct{}
	// ends returns where the tables' topics end, by partition, without
	// those that do not exist.
	ends func(ctx context.Context, d Destination) (map[cdc.Table][]int64, error)
	// start catches a table up once.
	start func(ctx context.Context, d Destination, t DestinationTable) outcome
	// upToDate is told the tables that have everything their topics hold.
	upToDate func(d Destination, tables []cdc.Table)
	// refused is told why the account refuses the sign-in, which stops
	// every table.
	refused func(ctx context.Context, d Destination, err error)
	logger  *slog.Logger

	schedule schedule
	// signatures are what each table's resync waits for (tableSignature),
	// and attention the destination's Attention, as last seen.
	signatures map[cdc.Table]string
	attention  string
	// unanswered says Kafka did not answer the last time.
	unanswered bool
}

// ended is a table's start that ended.
type ended struct {
	table   cdc.Table
	outcome outcome
}

// run streams until ctx ends or the destination no longer streams, and
// returns once every start under way has ended.
func (s *stream) run(ctx context.Context) {
	starts := make(chan ended)
	defer func() {
		for s.schedule.running() > 0 {
			end := <-starts
			s.schedule.finished(end.table, end.outcome, time.Now())
		}
	}()
	first, _ := s.latest()
	s.attention = first.Attention
	ticker := time.NewTicker(s.every)
	defer ticker.Stop()
	for look := true; ; {
		d, streams := s.latest()
		if ctx.Err() != nil || !streams {
			return
		}
		s.follow(d)
		if look {
			s.look(ctx, d)
		}
		for _, table := range s.schedule.due(time.Now()) {
			i := slices.IndexFunc(d.Tables, func(t DestinationTable) bool { return t.Table == table })
			go func() { starts <- ended{table, s.start(ctx, d, d.Tables[i])} }()
		}
		select {
		case <-ctx.Done():
		case <-ticker.C:
			look = true
		case <-s.wake:
			look = true
		case end := <-starts:
			look = false
			if end.outcome.kind == signInRefused && s.schedule.saysWhy(end.table) && ctx.Err() == nil {
				s.refused(ctx, d, end.outcome.err)
			}
			s.schedule.finished(end.table, end.outcome, time.Now())
		}
	}
}

// follow takes the destination as it is now: its tables, those whose
// resyncs have work to do, which start at once, and an admin's change, which
// may have put right what stopped the others.
func (s *stream) follow(d Destination) {
	tables := make([]cdc.Table, len(d.Tables))
	signatures := map[cdc.Table]string{}
	var changed []cdc.Table
	for i, t := range d.Tables {
		tables[i] = t.Table
		signatures[t.Table] = tableSignature(d, t)
		if before, known := s.signatures[t.Table]; known && before != signatures[t.Table] {
			changed = append(changed, t.Table)
		}
	}
	s.schedule.keep(tables)
	if d.Attention != s.attention {
		changed = append(changed, s.schedule.behind()...)
	}
	if len(changed) > 0 || d.Attention != s.attention {
		s.schedule.startNow(changed...)
	}
	s.signatures, s.attention = signatures, d.Attention
}

// look has the schedule see where the tables' topics end now. Without
// Kafka's answer it sees nothing, and the tables' caught-up times stop,
// which the alert sees.
func (s *stream) look(ctx context.Context, d Destination) {
	ctx, cancel := context.WithTimeout(ctx, lookTimeout)
	defer cancel()
	ends, err := s.ends(ctx, d)
	if err != nil {
		if !s.unanswered {
			s.logger.Warn("Kafka does not say where the tables' topics end", "destination", d.Name, "error", err.Error())
		}
		s.unanswered = true
		return
	}
	s.unanswered = false
	s.upToDate(d, s.schedule.observe(ends, time.Now()))
}

const (
	// lookEvery is how often a stream asks Kafka where its topics end.
	lookEvery = time.Second
	// lookTimeout bounds how long it waits for the answer.
	lookTimeout = 10 * time.Second
)

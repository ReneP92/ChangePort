package console

import (
	"context"
	"slices"
	"strings"
	"time"

	"github.com/ReneP92/changeport/internal/console/api"
	"github.com/ReneP92/changeport/internal/metrics"
)

// numbersLeftOutWindow is how far back a source's page shows numbers that
// were left out.
const numbersLeftOutWindow = 7 * 24 * time.Hour

// numbersLeftOutWait is how long a source's page waits for them.
const numbersLeftOutWait = 3 * time.Second

// unquote undoes the quoting of names in the Connect worker's management
// beans (Java's ObjectName.quote), which the metric's labels keep.
var unquote = strings.NewReplacer(`\\`, `\`, `\"`, `"`, `\*`, `*`, `\?`, `?`, `\n`, "\n")

// addNumbersLeftOut adds the columns of the source's tables that had a number
// that cannot be written (docs/cdc.md). It adds none when the metrics store
// can't say, as the source is no less useful without them.
func (s *Server) addNumbersLeftOut(ctx context.Context, customerID string, source *api.PostgresSource) {
	if s.metrics == nil {
		return
	}
	ctx, cancel := context.WithTimeout(ctx, numbersLeftOutWait)
	defer cancel()
	left, err := s.metrics.Instant(ctx, customerID, metrics.SourceNumbersLeftOut, metrics.Filter{Window: numbersLeftOutWindow}, time.Now())
	if err != nil {
		s.logger.WarnContext(ctx, "could not read which numbers sources left out", "customer", customerID, "error", err.Error())
		return
	}
	for i := range source.Tables {
		table := &source.Tables[i]
		columns := []api.NumbersLeftOut{}
		for _, series := range left {
			l := series.Labels
			if l["source"] != source.Name || unquote.Replace(l["schema"]) != table.Schema || unquote.Replace(l["table"]) != table.Name {
				continue
			}
			lost := api.NumbersLeftOutLostValue
			if l["lost"] == "row" {
				lost = api.NumbersLeftOutLostRow
			}
			columns = append(columns, api.NumbersLeftOut{Column: unquote.Replace(l["column"]), Lost: lost, LastAt: time.Unix(int64(value(series)), 0).UTC()})
		}
		slices.SortFunc(columns, func(a, b api.NumbersLeftOut) int { return strings.Compare(a.Column, b.Column) })
		table.NumbersLeftOut = &columns
	}
}

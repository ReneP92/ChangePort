package schemachange

import (
	"fmt"
	"math"
	"slices"
	"strings"
)

// Bounds on what Describe says, which keeps a wide change's message short.
const (
	maxDescribedChanges = 10
	maxConsequences     = 5
)

// Describe says in plain words what a version changed and what that does to
// the topic's consumers, such as "column qty went from int to long.
// Consumers still on the previous schema fail on new messages." It starts in
// lowercase, to follow what it changed in, such as a table's name. It names
// the first changes and the worst consequences.
func Describe(r Result) string {
	if len(r.Changes) == 0 {
		return "nothing that consumers see changed."
	}
	parts := whatChanged(r.Changes[:min(len(r.Changes), maxDescribedChanges)], r.Key)
	switch more := len(r.Changes) - maxDescribedChanges; {
	case more == 1:
		parts = append(parts, "1 more change")
	case more > 1:
		parts = append(parts, fmt.Sprintf("%d more changes", more))
	}
	found := consequences(r)
	return list(parts) + ". " + strings.Join(found[:min(len(found), maxConsequences)], " ")
}

// whatChanged says what each change did, with consecutive columns added or
// dropped together.
func whatChanged(changes []Change, key bool) []string {
	var parts []string
	for i := 0; i < len(changes); {
		c := changes[i]
		if c.Kind == ColumnAdded || c.Kind == ColumnDropped {
			columns := []string{c.Column}
			for i++; i < len(changes) && changes[i].Kind == c.Kind; i++ {
				columns = append(columns, changes[i].Column)
			}
			parts = append(parts, addedOrDropped(c.Kind, columns, key))
			continue
		}
		parts = append(parts, sentence(c))
		i++
	}
	return parts
}

func addedOrDropped(kind Kind, columns []string, key bool) string {
	subject := "column " + columns[0] + " was"
	if len(columns) > 1 {
		subject = "columns " + list(columns) + " were"
	}
	switch {
	case key && kind == ColumnAdded:
		return strings.Replace(strings.Replace(subject, " was", " joined", 1), " were", " joined", 1) + " the key"
	case key:
		return strings.Replace(strings.Replace(subject, " was", " left", 1), " were", " left", 1) + " the key"
	case kind == ColumnAdded:
		return subject + " added"
	}
	return subject + " dropped"
}

func sentence(c Change) string {
	from, to := c.From, c.To
	if strings.HasSuffix(from, " or null") && strings.HasSuffix(to, " or null") {
		from, to = strings.TrimSuffix(from, " or null"), strings.TrimSuffix(to, " or null")
	}
	switch c.Kind {
	case ColumnRenamed:
		return fmt.Sprintf("column %s looks renamed to %s", c.Column, c.NewColumn)
	case NullAllowed:
		return fmt.Sprintf("column %s now allows null", c.Column)
	case NullForbidden:
		return fmt.Sprintf("column %s no longer allows null", c.Column)
	case DefaultChanged:
		return fmt.Sprintf("column %s's default changed", c.Column)
	}
	return fmt.Sprintf("column %s went from %s to %s", c.Column, from, to)
}

// consequences says what the changes do to consumers, the worst first, each
// once.
func consequences(r Result) []string {
	type consequence struct {
		severity Severity
		text     string
	}
	var found []consequence
	add := func(severity Severity, format string, args ...any) {
		text := fmt.Sprintf(format, args...)
		if !slices.ContainsFunc(found, func(c consequence) bool { return c.text == text }) {
			found = append(found, consequence{severity, text})
		}
	}
	if r.Key {
		add(Dangerous, "Each row's changes now go under a new key: consumers that follow rows by key see a row under both keys, and a compacted topic keeps both.")
	}
	for _, c := range r.Changes {
		switch {
		case r.Key:
		case c.Kind == ScaleChanged:
			// Libraries that apply the reader's scale to the integer Avro
			// writes, as Java's (hack/cdc-schema-test.sh) and hamba/avro
			// (TestDecimalScaleMisreadsBothWays) do, misread both ways;
			// fastavro applies the writer's, and reads every value right.
			factor := math.Pow10(abs(c.ToScale - c.FromScale))
			larger, smaller := "too large", "too small"
			if c.ToScale < c.FromScale {
				larger, smaller = smaller, larger
			}
			// Each from the integer its writer's scale gives 6.5.
			newUnscaled, oldUnscaled := math.Round(6.5*math.Pow10(c.ToScale)), math.Round(6.5*math.Pow10(c.FromScale))
			add(Dangerous, "A consumer on a fixed schema, as with classes generated from it, can read column %s's values without an error, "+
				"but %.0f times %s on the previous schema, such as %.*f as %.*f, and %.0f times %s on the new one, such as %.*f as %.*f.",
				c.Column,
				factor, larger, c.ToScale, newUnscaled/math.Pow10(c.ToScale), c.FromScale, newUnscaled/math.Pow10(c.FromScale),
				factor, smaller, c.FromScale, oldUnscaled/math.Pow10(c.FromScale), c.ToScale, oldUnscaled/math.Pow10(c.ToScale))
		case c.Kind == ColumnRenamed && c.OldReadsNew && c.NewReadsOld:
			add(Dangerous, "Consumers read column %s as null in new messages, and column %s as null in older ones.", c.Column, c.NewColumn)
		case c.Kind == TypeChanged && c.Severity == Dangerous && (c.OldReadsNew || c.NewReadsOld):
			from, to := strings.TrimSuffix(c.From, " or null"), strings.TrimSuffix(c.To, " or null")
			if c.OldReadsNew {
				add(Dangerous, "Consumers still on the previous schema read column %s's new values as %s, without an error.", c.Column, from)
			}
			if c.NewReadsOld {
				add(Dangerous, "Consumers on the new schema read column %s's older values as %s, without an error.", c.Column, to)
			}
		case c.Kind == NullAllowed:
			add(Caution, "Consumers still on the previous schema fail on the first null in column %s.", c.Column)
		case c.Kind == NullForbidden:
			add(Caution, "Consumers on the new schema fail on an older message with a null in column %s.", c.Column)
		case c.Kind == PrecisionChanged && c.Severity == Caution:
			add(Caution, "Older messages can hold values in column %s wider than its new precision.", c.Column)
		}
		if c.Kind == NullAllowed || c.Kind == NullForbidden {
			continue
		}
		switch {
		case !c.OldReadsNew && !c.NewReadsOld:
			add(Dangerous, "Consumers on either schema fail on the other's messages.")
		case !c.OldReadsNew:
			add(Breaking, "Consumers still on the previous schema fail on new messages.")
		case !c.NewReadsOld:
			add(Breaking, "Consumers on the new schema fail on older messages, as when they read the topic from the start.")
		}
	}
	if len(found) == 0 {
		return []string{"Consumers on either schema read every message."}
	}
	slices.SortStableFunc(found, func(a, b consequence) int { return int(b.severity) - int(a.severity) })
	texts := make([]string, len(found))
	for i, c := range found {
		texts[i] = c.text
	}
	return texts
}

// list joins words as English does: "a", "a and b", "a, b, and c".
func list(words []string) string {
	switch len(words) {
	case 1:
		return words[0]
	case 2:
		return words[0] + " and " + words[1]
	}
	return strings.Join(words[:len(words)-1], ", ") + ", and " + words[len(words)-1]
}

func abs(n int) int {
	if n < 0 {
		return -n
	}
	return n
}

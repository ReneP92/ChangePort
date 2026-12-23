package schemachange

import (
	"fmt"
	"math"
	"slices"
	"strings"
)

// Bounds on what Describe says, which keeps a wide change's message short,
// and on the names in it, which a customer's own schema can make as long as
// they like.
const (
	maxDescribedChanges = 10
	maxConsequences     = 5
	maxListedValues     = 5
	maxNameLength       = 100
	maxTypeLength       = 200
)

// Unit is what a topic's readers call a part of its messages: a Postgres
// table's topic has the table's columns, and any other its schema's fields.
type Unit string

// The units.
const (
	Columns Unit = "column"
	Fields  Unit = "field"
)

// Describe says in plain words what a version changed and what that does to
// the topic's consumers, such as "column qty went from int to long.
// Consumers still on the previous schema fail on new messages." It starts in
// lowercase, to follow what it changed in, such as a table's name. It names
// the first changes and the worst consequences.
func Describe(r Result, unit Unit) string {
	if len(r.Changes) == 0 {
		return "nothing that consumers see changed."
	}
	changes := make([]Change, len(r.Changes))
	for i, c := range r.Changes {
		changes[i] = c.Shortened()
	}
	r.Changes = changes
	parts := whatChanged(r.Changes[:min(len(r.Changes), maxDescribedChanges)], r.Key, unit)
	switch more := len(r.Changes) - maxDescribedChanges; {
	case more == 1:
		parts = append(parts, "1 more change")
	case more > 1:
		parts = append(parts, fmt.Sprintf("%d more changes", more))
	}
	found := consequences(r, unit)
	return list(parts) + ". " + strings.Join(found[:min(len(found), maxConsequences)], " ")
}

// Shortened is the change with its long names cut short, to show and to keep.
func (c Change) Shortened() Change {
	c.Column, c.NewColumn = shortened(c.Column, maxNameLength), shortened(c.NewColumn, maxNameLength)
	c.From, c.To = shortened(c.From, maxTypeLength), shortened(c.To, maxTypeLength)
	c.FromDefault, c.ToDefault = shortened(c.FromDefault, maxNameLength), shortened(c.ToDefault, maxNameLength)
	c.Gained, c.Lost = listed(c.Gained), listed(c.Lost)
	return c
}

func shortened(s string, length int) string {
	if runes := []rune(s); len(runes) > length {
		return string(runes[:length-3]) + "..."
	}
	return s
}

// listed is the first of an enum's values, and how many more there are.
func listed(values []string) []string {
	if len(values) <= maxListedValues {
		return shortenedAll(values)
	}
	return append(shortenedAll(values[:maxListedValues-1]), fmt.Sprintf("%d more", len(values)-maxListedValues+1))
}

func shortenedAll(values []string) []string {
	out := make([]string, len(values))
	for i, v := range values {
		out[i] = shortened(v, maxNameLength)
	}
	return out
}

// whatChanged says what each change did, with consecutive columns added or
// dropped together.
func whatChanged(changes []Change, key bool, unit Unit) []string {
	var parts []string
	for i := 0; i < len(changes); {
		c := changes[i]
		if c.Kind == ColumnAdded || c.Kind == ColumnDropped {
			columns := []string{c.Column}
			for i++; i < len(changes) && changes[i].Kind == c.Kind; i++ {
				columns = append(columns, changes[i].Column)
			}
			parts = append(parts, addedOrDropped(c.Kind, columns, key, unit))
			continue
		}
		parts = append(parts, sentence(c, unit))
		i++
	}
	return parts
}

func addedOrDropped(kind Kind, columns []string, key bool, unit Unit) string {
	subject, were := fmt.Sprintf("%s %s", unit, columns[0]), "was"
	if len(columns) > 1 {
		subject, were = fmt.Sprintf("%ss %s", unit, list(columns)), "were"
	}
	switch {
	case key && kind == ColumnAdded:
		return subject + " joined the key"
	case key:
		return subject + " left the key"
	case kind == ColumnAdded:
		return fmt.Sprintf("%s %s added", subject, were)
	}
	return fmt.Sprintf("%s %s dropped", subject, were)
}

func sentence(c Change, unit Unit) string {
	from, to := c.From, c.To
	if strings.HasSuffix(from, " or null") && strings.HasSuffix(to, " or null") {
		from, to = strings.TrimSuffix(from, " or null"), strings.TrimSuffix(to, " or null")
	}
	switch c.Kind {
	case ColumnRenamed:
		if c.Aliased {
			return fmt.Sprintf("%s %s was renamed to %s", unit, c.Column, c.NewColumn)
		}
		return fmt.Sprintf("%s %s looks renamed to %s", unit, c.Column, c.NewColumn)
	case NullAllowed:
		return fmt.Sprintf("%s %s now allows null", unit, c.Column)
	case NullForbidden:
		return fmt.Sprintf("%s %s no longer allows null", unit, c.Column)
	case DefaultChanged:
		return fmt.Sprintf("%s %s's default changed", unit, c.Column)
	case ValuesChanged:
		var did []string
		if len(c.Gained) > 0 {
			did = append(did, "gained "+values(c.Gained))
		}
		if len(c.Lost) > 0 {
			did = append(did, "lost "+values(c.Lost))
		}
		return fmt.Sprintf("enum %s %s", c.Column, strings.Join(did, " and "))
	}
	return fmt.Sprintf("%s %s went from %s to %s", unit, c.Column, from, to)
}

func values(names []string) string {
	if len(names) == 1 {
		return "the value " + names[0]
	}
	return "the values " + list(names)
}

// asDefault says what a consumer reads for a column that a message lacks.
func asDefault(value string) string {
	switch value {
	case "null":
		return "null"
	case "":
		return "its default"
	}
	return "its default, " + value + ","
}

// consequences says what the changes do to consumers, the worst first, each
// once.
func consequences(r Result, unit Unit) []string {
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
			add(Dangerous, "A consumer on a fixed schema, as with classes generated from it, can read %s %s's values without an error, "+
				"but %.0f times %s on the previous schema, such as %.*f as %.*f, and %.0f times %s on the new one, such as %.*f as %.*f.",
				unit, c.Column,
				factor, larger, c.ToScale, newUnscaled/math.Pow10(c.ToScale), c.FromScale, newUnscaled/math.Pow10(c.FromScale),
				factor, smaller, c.FromScale, oldUnscaled/math.Pow10(c.FromScale), c.ToScale, oldUnscaled/math.Pow10(c.ToScale))
		case c.Kind == ColumnRenamed && c.OldReadsNew && c.NewReadsOld && !c.Aliased:
			add(Dangerous, "Consumers read %s %s as %s in new messages, and %s %s as %s in older ones.",
				unit, c.Column, asDefault(c.FromDefault), unit, c.NewColumn, asDefault(c.ToDefault))
		case c.Kind == ColumnRenamed && c.OldReadsNew:
			add(Dangerous, "Consumers still on the previous schema read %s %s as %s in new messages.", unit, c.Column, asDefault(c.FromDefault))
		case c.Kind == ColumnRenamed && c.NewReadsOld && !c.Aliased:
			add(Dangerous, "Consumers on the new schema read %s %s as %s in older messages.", unit, c.NewColumn, asDefault(c.ToDefault))
		case c.Kind == ValuesChanged:
			switch {
			case len(c.Gained) == 0:
			case c.OldReadsNew:
				add(Caution, "Consumers still on the previous schema read enum %s's new values as its default, %s.", c.Column, c.FromDefault)
			default:
				add(Caution, "Consumers still on the previous schema fail on the first new value of enum %s.", c.Column)
			}
			switch {
			case len(c.Lost) == 0:
			case c.NewReadsOld:
				add(Caution, "Consumers on the new schema read the values enum %s lost as its default, %s, in older messages.", c.Column, c.ToDefault)
			default:
				add(Caution, "Consumers on the new schema fail on an older message with a value enum %s lost.", c.Column)
			}
		case c.Kind == TypeChanged && c.Severity == Dangerous && (c.OldReadsNew || c.NewReadsOld):
			from, to := strings.TrimSuffix(c.From, " or null"), strings.TrimSuffix(c.To, " or null")
			if c.OldReadsNew {
				add(Dangerous, "Consumers still on the previous schema read %s %s's new values as %s, without an error.", unit, c.Column, from)
			}
			if c.NewReadsOld {
				add(Dangerous, "Consumers on the new schema read %s %s's older values as %s, without an error.", unit, c.Column, to)
			}
		case c.Kind == NullAllowed:
			add(Caution, "Consumers still on the previous schema fail on the first null in %s %s.", unit, c.Column)
		case c.Kind == NullForbidden:
			add(Caution, "Consumers on the new schema fail on an older message with a null in %s %s.", unit, c.Column)
		case c.Kind == PrecisionChanged && c.Severity == Caution:
			add(Caution, "Older messages can hold values in %s %s wider than its new precision.", unit, c.Column)
		}
		if c.Kind == NullAllowed || c.Kind == NullForbidden || c.Kind == ValuesChanged {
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

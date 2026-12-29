package snowflake

// MaxTables is the most tables a destination delivers, as its resource
// allows.
const MaxTables = 200

// Pace is how often a destination's tables catch up, which decides the
// warehouse's credits (docs/snowflake.md, Cost).
type Pace struct {
	IntervalSeconds int32
	Label           string
	// CreditsPerMonth is about what an extra-small warehouse of the
	// destination's own, suspended a minute after its last query, uses a
	// month at the pace for a destination of a few tables: at least a
	// minute each catch-up, as Snowflake bills a resumed warehouse.
	CreditsPerMonth float64
}

// Paces are the paces a destination in batch may be given, the most often
// first. Its resource's intervalSeconds also allows 60, for the tests and
// for destinations from before streaming, which costs a busy source's
// destination the same and lands its changes sooner.
var Paces = []Pace{
	{300, "Every 5 minutes", 150},
	{900, "Every 15 minutes", 50},
	{3600, "Every hour", 13},
	{21600, "Every 6 hours", 2},
	{86400, "Once a day", 0.5},
}

// StreamingCreditsPerMonth is about what an extra-small warehouse of the
// destination's own uses a month for a streaming destination of a few tables
// whose source is busy around the clock: 730 as it never suspends, and what
// its merges use of Snowflake's cloud services past the tenth of that which
// is free, as measured with 5 tables (docs/snowflake.md, Cost).
const StreamingCreditsPerMonth = 900

// DefaultIntervalSeconds is a destination's pace unless it chooses one.
const DefaultIntervalSeconds = 900

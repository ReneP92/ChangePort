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

// Paces are the paces a destination may have, as its resource's
// intervalSeconds allows them, the most often first.
var Paces = []Pace{
	{60, "About every minute", 730},
	{300, "Every 5 minutes", 150},
	{900, "Every 15 minutes", 50},
	{3600, "Every hour", 13},
	{21600, "Every 6 hours", 2},
	{86400, "Once a day", 0.5},
}

// DefaultIntervalSeconds is a destination's pace unless it chooses one.
const DefaultIntervalSeconds = 900

package rowcount

import (
	"crypto/sha256"
	"encoding/hex"
	"slices"
	"strconv"
	"strings"
)

// Partitions are the partitions of a table that hold rows themselves, by
// rising ID. An ordinary table's are nil.
type Partitions []Partition

// Partition is one of a table's partitions.
type Partition struct {
	// ID is its OID, which is greater than those of tables made before it
	// until the counter starts over after four billion.
	ID int64
	// Storage is its file's name, which a truncate replaces.
	Storage string
	// Unused says that no row was ever written to its storage.
	Unused bool
}

// PartitionChange is what became of a table's partitions since they were
// noted.
type PartitionChange int

const (
	// PartitionsSame are partitions of which none came with rows or went.
	PartitionsSame PartitionChange = iota
	// PartitionsAdded are the same and new ones, which may have come with
	// rows.
	PartitionsAdded
	// PartitionsChanged are any others.
	PartitionsChanged
)

// Note returns what Since needs to know of the partitions later, which is
// short however many there are, and empty for an ordinary table.
func (p Partitions) Note() string {
	if p == nil {
		return ""
	}
	last := int64(0)
	if len(p) > 0 {
		last = p[len(p)-1].ID
	}
	return strconv.FormatInt(last, 10) + ":" + p.digest()
}

func (p Partitions) digest() string {
	var all strings.Builder
	for _, of := range p {
		all.WriteString(strconv.FormatInt(of.ID, 10) + ":" + of.Storage + ",")
	}
	sum := sha256.Sum256([]byte(all.String()))
	return hex.EncodeToString(sum[:])
}

// Since returns what changed since the partitions were noted.
func (p Partitions) Since(note string) PartitionChange {
	if p.Note() == note {
		return PartitionsSame
	}
	lastNoted, digest, _ := strings.Cut(note, ":")
	last, err := strconv.ParseInt(lastNoted, 10, 64)
	if err != nil || p == nil {
		return PartitionsChanged
	}
	added := slices.IndexFunc(p, func(of Partition) bool { return of.ID > last })
	if added < 0 || p[:added].digest() != digest {
		return PartitionsChanged
	}
	if slices.ContainsFunc(p[added:], func(of Partition) bool { return !of.Unused }) {
		return PartitionsAdded
	}
	return PartitionsSame
}

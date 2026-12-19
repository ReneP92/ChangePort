// Package customsource holds the rules a topic meets to join a custom source
// (docs/custom-sources.md), which the custom source controller applies
// before the topic joins, and the console before an admin adds it.
package customsource

import (
	"context"
	"fmt"
	"slices"
	"strings"

	"github.com/hamba/avro/v2"

	"github.com/ReneP92/changeport/internal/cdc"
	"github.com/ReneP92/changeport/internal/schemaregistry"
)

// Topics reads a customer's topics.
type Topics interface {
	// Describe returns those of the named topics that exist.
	Describe(ctx context.Context, namespace string, names []string) (map[string]TopicState, error)
}

// TopicState is what the rules need to know of a topic.
type TopicState struct {
	// Compacted reports whether its cleanup policy compacts it.
	Compacted bool
	// Ends are its partitions' end offsets.
	Ends map[int32]int64
}

// Registry reads a customer's schema registry's subjects.
type Registry interface {
	// Subjects lists the registry's subjects.
	Subjects(ctx context.Context, namespace string) ([]string, error)
	// Schemas returns a subject's versions, oldest first; none when there
	// is no such subject.
	Schemas(ctx context.Context, namespace, subject string) ([]schemaregistry.RegisteredSchema, error)
}

// UnreachableError is Kafka or the schema registry not answering a check.
type UnreachableError struct {
	// What the check could not do, such as "reach the schema registry".
	What string
	Err  error
}

func (e *UnreachableError) Error() string { return fmt.Sprintf("can't %s: %v", e.What, e.Err) }

func (e *UnreachableError) Unwrap() error { return e.Err }

// Check returns those of the named topics that may join a custom source in
// namespace, with their state, and why each of the others may not: a topic
// under the prefix of one of the Postgres sources is theirs, and a topic
// joins once it exists, keeps every message, and its schemas meet the rules.
// Without a registry, as before a customer's first source brings one up,
// the schemas are not checked.
func Check(ctx context.Context, topics Topics, registry Registry, namespace string, postgres, names []string) (map[string]TopicState, []string, error) {
	var refusals, candidates []string
	for _, topic := range names {
		if owner := cdc.SourceOfTopic(topic, postgres); owner != "" {
			refusals = append(refusals, fmt.Sprintf("Topic %s starts with %s., the prefix of Postgres source %s, and only that source writes it.", topic, owner, owner))
		} else {
			candidates = append(candidates, topic)
		}
	}
	joinable := map[string]TopicState{}
	if len(candidates) == 0 {
		return joinable, refusals, nil
	}
	states, err := topics.Describe(ctx, namespace, candidates)
	if err != nil {
		return nil, nil, &UnreachableError{What: "read the source's topics", Err: err}
	}
	var subjects []string
	if registry != nil {
		if subjects, err = registry.Subjects(ctx, namespace); err != nil {
			return nil, nil, &UnreachableError{What: "reach the schema registry", Err: err}
		}
	}
	for _, topic := range candidates {
		state, ok := states[topic]
		if !ok {
			refusals = append(refusals, fmt.Sprintf("Topic %s does not exist. Create it, and it joins the source.", topic))
			continue
		}
		if state.Compacted {
			refusals = append(refusals, fmt.Sprintf("Topic %s is compacted, and a source's topics keep every message.", topic))
			continue
		}
		if registry != nil {
			why, err := schemasRefused(ctx, registry, namespace, topic, subjects)
			if err != nil {
				return nil, nil, &UnreachableError{What: "reach the schema registry", Err: err}
			}
			if why != "" {
				refusals = append(refusals, why)
				continue
			}
		}
		joinable[topic] = state
	}
	return joinable, refusals, nil
}

// schemasRefused says why a topic's schemas break a custom source's rules,
// or "": its schemas are under <topic>-key and <topic>-value only, its key
// has at most one version, and its values' versions each read what any
// other wrote. Subjects of a topic whose name extends this one's, as
// <topic>-v2-value does, are that topic's.
func schemasRefused(ctx context.Context, registry Registry, namespace, topic string, subjects []string) (string, error) {
	key, value := topic+"-key", topic+"-value"
	for _, subject := range subjects {
		rest, ok := strings.CutPrefix(subject, topic+"-")
		if !ok || subject == key || subject == value || strings.HasSuffix(rest, "-key") || strings.HasSuffix(rest, "-value") {
			continue
		}
		return fmt.Sprintf("Topic %s has schemas under %s, and a source's topic has them only under %s and %s.", topic, subject, key, value), nil
	}
	if slices.Contains(subjects, key) {
		versions, err := registry.Schemas(ctx, namespace, key)
		if err != nil {
			return "", err
		}
		if len(versions) > 1 {
			return fmt.Sprintf("The key of topic %s has %d schema versions, and a source's topic keeps one.", topic, len(versions)), nil
		}
	}
	if !slices.Contains(subjects, value) {
		return "", nil
	}
	versions, err := registry.Schemas(ctx, namespace, value)
	if err != nil {
		return "", err
	}
	parsed := make([]avro.Schema, len(versions))
	for i, version := range versions {
		if len(version.References) > 0 {
			return fmt.Sprintf("Version %d of %s refers to other subjects, and a source's topic has its records inline.", version.Version, value), nil
		}
		// Each version in a cache of its own, as they name the same records.
		if parsed[i], err = avro.ParseWithCache(version.Schema, "", &avro.SchemaCache{}); err != nil {
			return fmt.Sprintf("Version %d of %s is no Avro schema: %v.", version.Version, value, err), nil
		}
	}
	compatibility := avro.NewSchemaCompatibility()
	for i := range parsed {
		for j := i + 1; j < len(parsed); j++ {
			if compatibility.Compatible(parsed[i], parsed[j]) != nil || compatibility.Compatible(parsed[j], parsed[i]) != nil {
				return fmt.Sprintf("Versions %d and %d of %s can't each read what the other wrote, and a source's topic keeps every version readable both ways.",
					versions[i].Version, versions[j].Version, value), nil
			}
		}
	}
	return "", nil
}

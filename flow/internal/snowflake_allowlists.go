package internal

import (
	"fmt"
	"slices"
	"strings"

	"google.golang.org/protobuf/proto"

	"github.com/PeerDB-io/peerdb/flow/generated/protos"
)

// Install only on an existing exclusion-only mirror, or verify the exact
// installed policy again. Never replace an existing list or remove an exclusion.
func WithSnowflakeAllowlists(cfg *protos.FlowConnectionConfigsCore, req *protos.InstallSnowflakeAllowlistsRequest) (*protos.FlowConnectionConfigsCore, error) {
	if cfg == nil || req == nil || req.FlowJobName == "" || cfg.FlowJobName != req.FlowJobName ||
		req.RequestId == "" || cfg.Script != "" || cfg.InitialSnapshotOnly ||
		len(req.Tables) == 0 || len(cfg.TableMappings) != len(req.Tables) {
		return nil, fmt.Errorf("expected a complete policy for the exact CDC mirror without a script")
	}
	bySource := make(map[string]*protos.SnowflakeAllowlist, len(req.Tables))
	destinations := make(map[string]bool, len(req.Tables))
	for _, t := range req.Tables {
		if t == nil || t.SourceTableIdentifier == "" || t.DestinationTableIdentifier == "" ||
			bySource[t.SourceTableIdentifier] != nil || destinations[t.DestinationTableIdentifier] || len(t.PostgresInclude) == 0 {
			return nil, fmt.Errorf("expected unique source and destination tables with nonempty lists")
		}
		bySource[t.SourceTableIdentifier] = t
		destinations[t.DestinationTableIdentifier] = true
		seen := make(map[string]bool)
		for _, names := range [][]string{t.PostgresInclude, t.Exclude, t.UnlistedColumns} {
			for _, name := range names {
				if strings.TrimSpace(name) == "" || seen[name] || strings.EqualFold(name, cfg.SoftDeleteColName) ||
					strings.EqualFold(name, cfg.SyncedAtColName) {
					return nil, fmt.Errorf("invalid or overlapping column %q in %s", name, t.SourceTableIdentifier)
				}
				seen[name] = true
			}
		}
		for i, name := range t.PendingColumns {
			if !slices.Contains(t.PostgresInclude, name) || slices.Contains(t.PendingColumns[:i], name) {
				return nil, fmt.Errorf("pending column %q must be selected exactly once", name)
			}
		}
	}

	updated := proto.CloneOf(cfg)
	for _, m := range updated.TableMappings {
		t := bySource[m.GetSourceTableIdentifier()]
		if t == nil || m.DestinationTableIdentifier != t.DestinationTableIdentifier || len(m.Columns) != 0 {
			return nil, fmt.Errorf("unexpected mapping or column transformation for %s", m.GetSourceTableIdentifier())
		}
		delete(bySource, m.SourceTableIdentifier)
		for _, excluded := range m.Exclude {
			if !slices.Contains(t.Exclude, excluded) {
				return nil, fmt.Errorf("cannot remove exclusion from %s", m.SourceTableIdentifier)
			}
		}
		if len(m.PostgresInclude) != 0 {
			if !slices.Equal(m.PostgresInclude, t.PostgresInclude) || !slices.Equal(m.Exclude, t.Exclude) {
				return nil, fmt.Errorf("cannot change existing allowlist for %s", m.SourceTableIdentifier)
			}
			continue
		}
		m.PostgresInclude = slices.Clone(t.PostgresInclude)
		m.Exclude = slices.Clone(t.Exclude)
	}
	return updated, nil
}

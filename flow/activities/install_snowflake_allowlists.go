package activities

import (
	"context"
	"slices"
	"time"

	"github.com/jackc/pgx/v5"
	"go.temporal.io/sdk/log"
	"google.golang.org/protobuf/proto"

	"github.com/PeerDB-io/peerdb/flow/connectors"
	connpostgres "github.com/PeerDB-io/peerdb/flow/connectors/postgres"
	"github.com/PeerDB-io/peerdb/flow/generated/protos"
	"github.com/PeerDB-io/peerdb/flow/internal"
	"github.com/PeerDB-io/peerdb/flow/pkg/common"
	"github.com/PeerDB-io/peerdb/flow/shared"
	"github.com/PeerDB-io/peerdb/flow/shared/types"
)

// CDC can record a new PostgreSQL enum as a string before its OID is known.
// Both use STRING in Snowflake. Accept only that direction on a non-key
// custom type, with every other field attribute identical.
func isRediscoveredSnowflakeEnum(table *protos.TableSchema, cached, source *protos.FieldDescription) bool {
	if table.System != protos.TypeSystem_Q || cached.Type != string(types.QValueKindString) ||
		source.Type != string(types.QValueKindEnum) || cached.TypeSchemaName == "" ||
		cached.TypeSchemaName == "pg_catalog" || cached.TypeModifier != -1 || slices.Contains(table.PrimaryKeyColumns, cached.Name) {
		return false
	}
	asEnum := proto.CloneOf(cached)
	asEnum.Type = source.Type
	return proto.Equal(asEnum, source)
}

// Retain the cache's order and metadata. Newly selected fields are never
// inserted into the cache: doing so would suppress normal CDC schema replay
// and make MERGE reference a column Snowflake doesn't have yet.
func projectSnowflakeSchema(t *protos.SnowflakeAllowlist, cached, source *protos.TableSchema) (*protos.TableSchema, error) {
	if source == nil || cached == nil || source.TableOid == 0 || cached.TableOid != source.TableOid ||
		cached.TableIdentifier != source.TableIdentifier || source.TableIdentifier != t.SourceTableIdentifier ||
		source.System != cached.System || source.IsReplicaIdentityFull != cached.IsReplicaIdentityFull ||
		len(source.PrimaryKeyColumns) == 0 || !slices.Equal(source.PrimaryKeyColumns, cached.PrimaryKeyColumns) {
		return nil, invalidSnowflakeSchemaRefresh("missing or changed table or identity for %s", t.SourceTableIdentifier)
	}
	for _, key := range source.PrimaryKeyColumns {
		if !slices.Contains(t.PostgresInclude, key) || slices.Contains(t.PendingColumns, key) {
			return nil, invalidSnowflakeSchemaRefresh("missing replica identity %s.%s", t.SourceTableIdentifier, key)
		}
	}
	// WithSnowflakeAllowlists already checked uniqueness and disjointness.
	fields := make(map[string]*protos.FieldDescription, len(source.Columns))
	for _, f := range source.Columns {
		fields[f.Name] = f
	}
	if len(fields) != len(t.PostgresInclude)+len(t.Exclude)+len(t.UnlistedColumns) {
		return nil, invalidSnowflakeSchemaRefresh("source columns changed for %s", t.SourceTableIdentifier)
	}
	for _, group := range [][]string{t.PostgresInclude, t.Exclude, t.UnlistedColumns} {
		for _, name := range group {
			if fields[name] == nil {
				return nil, invalidSnowflakeSchemaRefresh("missing physical column %s.%s", t.SourceTableIdentifier, name)
			}
		}
	}
	projected := proto.CloneOf(cached)
	kept := projected.Columns[:0]
	for _, f := range projected.Columns {
		current := fields[f.Name]
		if current == nil || slices.Contains(t.PendingColumns, f.Name) {
			return nil, invalidSnowflakeSchemaRefresh("unexpected cached column %s.%s", t.SourceTableIdentifier, f.Name)
		}
		delete(fields, f.Name)
		if !slices.Contains(t.PostgresInclude, f.Name) {
			continue
		}
		if f.Type != current.Type && isRediscoveredSnowflakeEnum(cached, f, current) {
			f.Type = current.Type
		}
		// Initial schema discovery doesn't include the default expression
		// captured on an ADD COLUMN. Preserve this and relaxed nullability.
		if f.Type != current.Type || f.TypeSchemaName != current.TypeSchemaName ||
			f.TypeModifier != current.TypeModifier || (!f.Nullable && current.Nullable) {
			return nil, invalidSnowflakeSchemaRefresh("type drift for %s.%s", t.SourceTableIdentifier, f.Name)
		}
		kept = append(kept, f)
	}
	if len(kept) != len(t.PostgresInclude)-len(t.PendingColumns) {
		return nil, invalidSnowflakeSchemaRefresh("missing approved cached column in %s", t.SourceTableIdentifier)
	}
	projected.Columns = kept
	return projected, nil
}

func commitSnowflakeAllowlists(
	ctx context.Context, tx pgx.Tx, logger log.Logger, before, after *protos.FlowConnectionConfigsCore,
	tables []*protos.SnowflakeAllowlist, source map[string]*protos.TableSchema,
) (int64, error) {
	var data []byte
	if err := tx.QueryRow(ctx, "SELECT config_proto FROM flows WHERE name=$1 AND status=$2 FOR UPDATE",
		before.FlowJobName, protos.FlowStatus_STATUS_PAUSED).Scan(&data); err != nil {
		return 0, err
	}
	var stored protos.FlowConnectionConfigsCore
	if err := proto.Unmarshal(data, &stored); err != nil {
		return 0, err
	}
	// An activity retry after an uncertain commit may see the exact target.
	installed := proto.Equal(&stored, after)
	if !installed && !proto.Equal(&stored, before) {
		return 0, invalidSnowflakeSchemaRefresh("catalog configuration changed, keep mirror paused")
	}
	// Never normalize under a changed schema. Decline an undrained pause
	// instead of consuming, moving or resetting either checkpoint here.
	var synced, normalized int64
	if err := tx.QueryRow(ctx, "SELECT sync_batch_id, normalize_batch_id FROM metadata_last_sync_state WHERE job_name=$1 FOR UPDATE",
		before.FlowJobName).Scan(&synced, &normalized); err != nil {
		return 0, err
	}
	if synced <= 0 || synced != normalized {
		return 0, invalidSnowflakeSchemaRefresh("require a completed, fully normalized batch, synced=%d normalized=%d", synced, normalized)
	}
	destinations := make([]string, len(tables))
	for i, t := range tables {
		destinations[i] = t.DestinationTableIdentifier
	}
	if _, err := tx.Exec(ctx, "SELECT table_name FROM table_schema_mapping WHERE flow_name=$1 AND table_name=ANY($2) FOR UPDATE",
		before.FlowJobName, destinations); err != nil {
		return 0, err
	}
	err := internal.ReadModifyWriteTableSchemasInTx(ctx, tx, logger, before.FlowJobName, destinations,
		func(cached map[string]*protos.TableSchema) (map[string]*protos.TableSchema, error) {
			changed := make(map[string]*protos.TableSchema)
			for _, t := range tables {
				name := t.DestinationTableIdentifier
				schema, err := projectSnowflakeSchema(t, cached[name], source[t.SourceTableIdentifier])
				if err != nil {
					return nil, err
				}
				if !proto.Equal(schema, cached[name]) {
					if installed {
						return nil, invalidSnowflakeSchemaRefresh("installed policy differs from cache for %s", name)
					}
					changed[name] = schema
				}
			}
			return changed, nil
		})
	if err != nil || installed {
		return normalized, err
	}
	data, err = proto.Marshal(after)
	if err != nil {
		return 0, err
	}
	_, err = tx.Exec(ctx, "UPDATE flows SET config_proto=$1, updated_at=now() WHERE name=$2", data, before.FlowJobName)
	return normalized, err
}

func (a *FlowableActivity) InstallSnowflakeAllowlists(
	ctx context.Context, cfg *protos.FlowConnectionConfigsCore, req *protos.InstallSnowflakeAllowlistsRequest,
) (int64, error) {
	after, err := internal.WithSnowflakeAllowlists(cfg, req)
	if err != nil {
		return 0, invalidSnowflakeSchemaRefresh("%s", err)
	}
	ctx = context.WithValue(ctx, shared.FlowNameKey, cfg.FlowJobName)
	stop := common.HeartbeatRoutine(ctx, func() string { return "checking Snowflake column policies" })
	defer stop()
	for peer, want := range map[string]protos.DBType{cfg.SourceName: protos.DBType_POSTGRES, cfg.DestinationName: protos.DBType_SNOWFLAKE} {
		got, err := connectors.LoadPeerType(ctx, a.CatalogPool, peer)
		if err != nil {
			return 0, err
		}
		if got != want || cfg.SourceName == cfg.DestinationName {
			return 0, invalidSnowflakeSchemaRefresh("expected PostgreSQL to Snowflake")
		}
	}
	source, closeSource, err := connectors.GetByNameAs[*connpostgres.PostgresConnector](ctx, cfg.Env, a.CatalogPool, cfg.SourceName)
	if err != nil {
		return 0, err
	}
	defer closeSource(ctx)
	// Discover physical metadata without a projection (LIMIT 0). No data copy.
	unfiltered := proto.CloneOf(cfg)
	for _, m := range unfiltered.TableMappings {
		m.PostgresInclude, m.Exclude = nil, nil
	}
	schemas, err := source.GetTableSchema(ctx, cfg.Env, cfg.Version, cfg.System, unfiltered.TableMappings)
	if err != nil {
		return 0, err
	}
	var boundary int64
	commitCtx, cancel := context.WithTimeout(ctx, 30*time.Second)
	defer cancel()
	err = pgx.BeginFunc(commitCtx, a.CatalogPool.Pool, func(tx pgx.Tx) error {
		var err error
		boundary, err = commitSnowflakeAllowlists(commitCtx, tx, internal.LoggerFromCtx(ctx), cfg, after, req.Tables, schemas)
		return err
	})
	return boundary, err
}

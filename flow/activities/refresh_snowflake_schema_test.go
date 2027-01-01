package activities

import (
	"context"
	"errors"
	"log/slog"
	"os"
	"slices"
	"testing"

	"github.com/jackc/pgx/v5"
	"github.com/stretchr/testify/require"
	"go.temporal.io/sdk/log"
	"go.temporal.io/sdk/temporal"
	"google.golang.org/protobuf/proto"

	"github.com/PeerDB-io/peerdb/flow/generated/protos"
	"github.com/PeerDB-io/peerdb/flow/internal"
	"github.com/PeerDB-io/peerdb/flow/pkg/common"
)

func snowflakeRefreshFixture() (
	*protos.FlowConnectionConfigsCore, *protos.RefreshSnowflakeSchemaRequest,
	map[string]*protos.TableSchema, map[string]*protos.TableSchema,
) {
	cfg := &protos.FlowConnectionConfigsCore{
		FlowJobName: "app", SourceName: "postgres", DestinationName: "snowflake",
		SoftDeleteColName: "_peerdb_is_deleted", SyncedAtColName: "_peerdb_synced_at",
		TableMappings: []*protos.TableMapping{{SourceTableIdentifier: "public.user", DestinationTableIdentifier: "raw.user"}},
	}
	req := &protos.RefreshSnowflakeSchemaRequest{
		FlowJobName: "app", RequestId: "refresh-password",
		Tables: []*protos.SnowflakeSchemaColumnRemoval{{SourceTableIdentifier: "public.user", Columns: []string{"password"}}},
	}
	old := &protos.TableSchema{
		TableIdentifier: "public.user", TableOid: 42, PrimaryKeyColumns: []string{"id"},
		Columns: []*protos.FieldDescription{{Name: "id", Type: "int64"}, {Name: "password", Type: "string"}, {Name: "name", Type: "string"}},
	}
	current := proto.CloneOf(old)
	current.Columns = slices.Delete(current.Columns, 1, 2)
	return cfg, req, map[string]*protos.TableSchema{"raw.user": old}, map[string]*protos.TableSchema{"public.user": current}
}

func requireInvalidRefresh(t *testing.T, err error) {
	t.Helper()
	var applicationError *temporal.ApplicationError
	require.ErrorAs(t, err, &applicationError)
	require.True(t, applicationError.NonRetryable())
}

func TestSnowflakeSchemaRefreshMappings(t *testing.T) {
	tests := map[string]func(*protos.FlowConnectionConfigsCore, *protos.RefreshSnowflakeSchemaRequest){
		"wrong mirror": func(_ *protos.FlowConnectionConfigsCore, req *protos.RefreshSnowflakeSchemaRequest) {
			req.FlowJobName = "other"
		},
		"missing request ID": func(_ *protos.FlowConnectionConfigsCore, req *protos.RefreshSnowflakeSchemaRequest) {
			req.RequestId = " "
		},
		"unknown table": func(_ *protos.FlowConnectionConfigsCore, req *protos.RefreshSnowflakeSchemaRequest) {
			req.Tables[0].SourceTableIdentifier = "public.other"
		},
		"duplicate table": func(_ *protos.FlowConnectionConfigsCore, req *protos.RefreshSnowflakeSchemaRequest) {
			req.Tables = append(req.Tables, proto.CloneOf(req.Tables[0]))
		},
		"no columns": func(_ *protos.FlowConnectionConfigsCore, req *protos.RefreshSnowflakeSchemaRequest) {
			req.Tables[0].Columns = nil
		},
		"empty column": func(_ *protos.FlowConnectionConfigsCore, req *protos.RefreshSnowflakeSchemaRequest) {
			req.Tables[0].Columns = []string{" "}
		},
		"duplicate column": func(_ *protos.FlowConnectionConfigsCore, req *protos.RefreshSnowflakeSchemaRequest) {
			req.Tables[0].Columns = []string{"password", "password"}
		},
		"soft delete column": func(_ *protos.FlowConnectionConfigsCore, req *protos.RefreshSnowflakeSchemaRequest) {
			req.Tables[0].Columns = []string{"_PEERDB_IS_DELETED"}
		},
		"sync timestamp": func(_ *protos.FlowConnectionConfigsCore, req *protos.RefreshSnowflakeSchemaRequest) {
			req.Tables[0].Columns = []string{"_peerdb_synced_at"}
		},
		"shared destination": func(cfg *protos.FlowConnectionConfigsCore, _ *protos.RefreshSnowflakeSchemaRequest) {
			cfg.TableMappings = append(cfg.TableMappings, &protos.TableMapping{SourceTableIdentifier: "public.other", DestinationTableIdentifier: "raw.user"})
		},
	}
	for name, change := range tests {
		t.Run(name, func(t *testing.T) {
			cfg, req, _, _ := snowflakeRefreshFixture()
			change(cfg, req)
			_, err := snowflakeSchemaRefreshMappings(cfg, req)
			requireInvalidRefresh(t, err)
		})
	}
}

func TestValidateSnowflakeSchemaRefresh(t *testing.T) {
	type change func(*protos.FlowConnectionConfigsCore, *protos.RefreshSnowflakeSchemaRequest, map[string]*protos.TableSchema, map[string]*protos.TableSchema)
	tests := map[string]change{
		"column still present": func(_ *protos.FlowConnectionConfigsCore, _ *protos.RefreshSnowflakeSchemaRequest, cached, source map[string]*protos.TableSchema) {
			source["public.user"] = proto.CloneOf(cached["raw.user"])
		},
		"excluded column still present": func(cfg *protos.FlowConnectionConfigsCore, _ *protos.RefreshSnowflakeSchemaRequest, cached, source map[string]*protos.TableSchema) {
			cfg.TableMappings[0].Exclude = []string{"password"}
			source["public.user"] = proto.CloneOf(cached["raw.user"])
		},
		"primary key": func(_ *protos.FlowConnectionConfigsCore, req *protos.RefreshSnowflakeSchemaRequest, _ map[string]*protos.TableSchema, _ map[string]*protos.TableSchema) {
			req.Tables[0].Columns = []string{"id", "password"}
		},
		"type change": func(_ *protos.FlowConnectionConfigsCore, _ *protos.RefreshSnowflakeSchemaRequest, _ map[string]*protos.TableSchema, source map[string]*protos.TableSchema) {
			source["public.user"].Columns[1].Type = "int64"
		},
		"nullability change": func(_ *protos.FlowConnectionConfigsCore, _ *protos.RefreshSnowflakeSchemaRequest, _ map[string]*protos.TableSchema, source map[string]*protos.TableSchema) {
			source["public.user"].Columns[1].Nullable = true
		},
		"type change with stale nullability": func(_ *protos.FlowConnectionConfigsCore, _ *protos.RefreshSnowflakeSchemaRequest, cached, source map[string]*protos.TableSchema) {
			cached["raw.user"].Columns[2].Nullable = true
			source["public.user"].Columns[1].Type = "int64"
		},
		"explicit different default": func(_ *protos.FlowConnectionConfigsCore, _ *protos.RefreshSnowflakeSchemaRequest, cached, source map[string]*protos.TableSchema) {
			cached["raw.user"].Columns[2].DefaultExpr = proto.String("old")
			source["public.user"].Columns[1].DefaultExpr = proto.String("new")
		},
		"type change with cached default": func(_ *protos.FlowConnectionConfigsCore, _ *protos.RefreshSnowflakeSchemaRequest, cached, source map[string]*protos.TableSchema) {
			cached["raw.user"].Columns[2].DefaultExpr = proto.String("false")
			source["public.user"].Columns[1].Type = "bool"
		},
		"reordered fields": func(_ *protos.FlowConnectionConfigsCore, _ *protos.RefreshSnowflakeSchemaRequest, _ map[string]*protos.TableSchema, source map[string]*protos.TableSchema) {
			slices.Reverse(source["public.user"].Columns)
		},
		"added column": func(_ *protos.FlowConnectionConfigsCore, _ *protos.RefreshSnowflakeSchemaRequest, _ map[string]*protos.TableSchema, source map[string]*protos.TableSchema) {
			source["public.user"].Columns = append(source["public.user"].Columns, &protos.FieldDescription{Name: "new", Type: "string"})
		},
		"unselected removed column": func(_ *protos.FlowConnectionConfigsCore, _ *protos.RefreshSnowflakeSchemaRequest, _ map[string]*protos.TableSchema, source map[string]*protos.TableSchema) {
			source["public.user"].Columns = source["public.user"].Columns[:1]
		},
		"recreated source table": func(_ *protos.FlowConnectionConfigsCore, _ *protos.RefreshSnowflakeSchemaRequest, _ map[string]*protos.TableSchema, source map[string]*protos.TableSchema) {
			source["public.user"].TableOid++
		},
		"missing catalog schema": func(_ *protos.FlowConnectionConfigsCore, _ *protos.RefreshSnowflakeSchemaRequest, cached map[string]*protos.TableSchema, _ map[string]*protos.TableSchema) {
			delete(cached, "raw.user")
		},
	}
	for name, change := range tests {
		t.Run(name, func(t *testing.T) {
			cfg, req, cached, source := snowflakeRefreshFixture()
			change(cfg, req, cached, source)
			_, err := validateSnowflakeSchemaRefresh(log.NewStructuredLogger(slog.Default()), cfg.TableMappings, req, cached, source)
			requireInvalidRefresh(t, err)
		})
	}

	t.Run("removes only selected columns and is idempotent", func(t *testing.T) {
		cfg, req, cached, source := snowflakeRefreshFixture()
		original := proto.CloneOf(cached["raw.user"])
		cached["raw.other"] = &protos.TableSchema{TableIdentifier: "public.other"}
		logger := log.NewStructuredLogger(slog.Default())
		result, err := validateSnowflakeSchemaRefresh(logger, cfg.TableMappings, req, cached, source)
		require.NoError(t, err)
		require.Len(t, result, 1)
		require.True(t, proto.Equal(source["public.user"], result["raw.user"]))
		require.True(t, proto.Equal(original, cached["raw.user"]), "validation must not mutate cached schema")
		second, err := validateSnowflakeSchemaRefresh(logger, cfg.TableMappings, req, result, source)
		require.NoError(t, err)
		require.True(t, proto.Equal(result["raw.user"], second["raw.user"]))
	})

	t.Run("preserves cached nullability after source SET NOT NULL", func(t *testing.T) {
		cfg, req, cached, source := snowflakeRefreshFixture()
		cached["raw.user"].Columns[2].Nullable = true
		originalCached := proto.CloneOf(cached["raw.user"])
		originalSource := proto.CloneOf(source["public.user"])
		expected := proto.CloneOf(originalCached)
		expected.Columns = slices.Delete(expected.Columns, 1, 2)
		logger := log.NewStructuredLogger(slog.Default())

		result, err := validateSnowflakeSchemaRefresh(logger, cfg.TableMappings, req, cached, source)
		require.NoError(t, err)
		require.True(t, proto.Equal(expected, result["raw.user"]), "only the selected column may change")
		require.True(t, proto.Equal(originalCached, cached["raw.user"]), "must not mutate the input cache")
		require.True(t, proto.Equal(originalSource, source["public.user"]), "must not mutate the source schema")
		second, err := validateSnowflakeSchemaRefresh(logger, cfg.TableMappings, req, result, source)
		require.NoError(t, err)
		require.True(t, proto.Equal(result["raw.user"], second["raw.user"]))
	})

	t.Run("preserves defaults recorded by CDC but absent from schema discovery", func(t *testing.T) {
		cfg, req, cached, source := snowflakeRefreshFixture()
		for _, name := range []string{"enabled", "managed"} {
			flag := &protos.FieldDescription{Name: name, Type: "bool", TypeModifier: -1, TypeSchemaName: "pg_catalog"}
			source["public.user"].Columns = append(source["public.user"].Columns, proto.CloneOf(flag))
			flag.DefaultExpr = proto.String("false")
			cached["raw.user"].Columns = append(cached["raw.user"].Columns, flag)
		}
		before := proto.CloneOf(cached["raw.user"])
		expected := proto.CloneOf(before)
		expected.Columns = slices.Delete(expected.Columns, 1, 2)
		fresh := proto.CloneOf(source["public.user"])
		logger := log.NewStructuredLogger(slog.Default())
		result, err := validateSnowflakeSchemaRefresh(logger, cfg.TableMappings, req, cached, source)
		require.NoError(t, err)
		require.True(t, proto.Equal(expected, result["raw.user"]))
		require.True(t, proto.Equal(before, cached["raw.user"]))
		require.True(t, proto.Equal(fresh, source["public.user"]))
		again, err := validateSnowflakeSchemaRefresh(logger, cfg.TableMappings, req, result, source)
		require.NoError(t, err)
		require.True(t, proto.Equal(expected, again["raw.user"]))
	})

	t.Run("reports drift across selected tables without exposing default values", func(t *testing.T) {
		cfg, req, cached, source := snowflakeRefreshFixture()
		cfg.TableMappings = append(cfg.TableMappings, &protos.TableMapping{SourceTableIdentifier: "public.org", DestinationTableIdentifier: "raw.org"})
		req.Tables = append(req.Tables, &protos.SnowflakeSchemaColumnRemoval{SourceTableIdentifier: "public.org", Columns: []string{"password"}})
		cached["raw.org"] = proto.CloneOf(cached["raw.user"])
		cached["raw.org"].TableIdentifier = "public.org"
		source["public.org"] = proto.CloneOf(source["public.user"])
		source["public.org"].TableIdentifier = "public.org"
		source["public.org"].Columns[1].DefaultExpr = proto.String("do-not-log")
		source["public.user"].Columns[1].Name = "renamed"
		result, err := validateSnowflakeSchemaRefresh(log.NewStructuredLogger(slog.Default()), cfg.TableMappings, req, cached, source)
		requireInvalidRefresh(t, err)
		require.Nil(t, result)
		for _, name := range []string{"public.user", "public.org", "name", "renamed"} {
			require.ErrorContains(t, err, name)
		}
		require.NotContains(t, err.Error(), "do-not-log")
	})

	t.Run("preserves existing exclusions", func(t *testing.T) {
		cfg, req, cached, source := snowflakeRefreshFixture()
		cfg.TableMappings[0].Exclude = []string{"private_note"}
		source["public.user"].Columns = append(source["public.user"].Columns, &protos.FieldDescription{Name: "private_note", Type: "string"})
		result, err := validateSnowflakeSchemaRefresh(log.NewStructuredLogger(slog.Default()), cfg.TableMappings, req, cached, source)
		require.NoError(t, err)
		require.Len(t, result["raw.user"].Columns, 2)
		require.Equal(t, []string{"private_note"}, cfg.TableMappings[0].Exclude)
	})
}

func TestRefreshSnowflakeSchemaDrainAndRetry(t *testing.T) {
	cfg, req, cached, source := snowflakeRefreshFixture()
	logger := log.NewStructuredLogger(slog.Default())
	normalized := int64(5)
	normalizeCalls := 0
	deps := snowflakeSchemaRefreshDeps{
		loadCatalog: func(context.Context) (map[string]*protos.TableSchema, error) { return cached, nil },
		loadSource:  func(context.Context) (map[string]*protos.TableSchema, error) { return source, nil },
		progress:    func(context.Context) (int64, int64, error) { return 6, normalized, nil },
		normalize: func(_ context.Context, boundary int64) error {
			require.Len(t, cached["raw.user"].Columns, 3, "pending rows must use the old schema")
			require.Equal(t, int64(6), boundary)
			normalizeCalls++
			normalized = boundary
			return nil
		},
		update: func(_ context.Context, modify func(map[string]*protos.TableSchema) (map[string]*protos.TableSchema, error)) error {
			replacements, err := modify(cached)
			if err == nil {
				for name, schema := range replacements {
					cached[name] = schema
				}
			}
			return err
		},
	}
	for range 2 {
		result, err := refreshSnowflakeSchema(t.Context(), logger, cfg.TableMappings, req, deps)
		require.NoError(t, err)
		require.Equal(t, int64(6), result.NormalizedBatchId)
		require.True(t, proto.Equal(source["public.user"], cached["raw.user"]))
	}
	require.Equal(t, 1, normalizeCalls, "retry after catalog commit must not repeat normalization")
}

func TestRefreshSnowflakeSchemaRejectsUnsafeCommit(t *testing.T) {
	for _, scenario := range []string{"normalization fails", "normalization incomplete", "sync advanced", "source changed", "catalog changed"} {
		t.Run(scenario, func(t *testing.T) {
			cfg, req, cached, source := snowflakeRefreshFixture()
			original := proto.CloneOf(cached["raw.user"])
			synced, normalized := int64(6), int64(5)
			committed := false
			sourceReads := 0
			deps := snowflakeSchemaRefreshDeps{
				loadCatalog: func(context.Context) (map[string]*protos.TableSchema, error) { return cached, nil },
				loadSource: func(context.Context) (map[string]*protos.TableSchema, error) {
					sourceReads++
					if scenario == "source changed" && sourceReads > 1 {
						source["public.user"] = proto.CloneOf(original)
					}
					return source, nil
				},
				progress: func(context.Context) (int64, int64, error) { return synced, normalized, nil },
				normalize: func(_ context.Context, boundary int64) error {
					if scenario == "normalization fails" {
						return errors.New("MERGE failed")
					}
					if scenario != "normalization incomplete" {
						normalized = boundary
					}
					if scenario == "sync advanced" {
						synced++
					}
					return nil
				},
				update: func(_ context.Context, modify func(map[string]*protos.TableSchema) (map[string]*protos.TableSchema, error)) error {
					current := map[string]*protos.TableSchema{"raw.user": proto.CloneOf(cached["raw.user"])}
					if scenario == "catalog changed" {
						current["raw.user"].Columns[2].Type = "int64"
					}
					_, err := modify(current)
					committed = err == nil
					return err
				},
			}
			_, err := refreshSnowflakeSchema(t.Context(), log.NewStructuredLogger(slog.Default()), cfg.TableMappings, req, deps)
			require.Error(t, err)
			require.False(t, committed)
			require.True(t, proto.Equal(original, cached["raw.user"]))
		})
	}
}

func TestRefreshSnowflakeSchemaProjectedColumns(t *testing.T) {
	cfg, req, _, _ := snowflakeRefreshFixture()
	mapping := cfg.TableMappings[0]
	mapping.PostgresInclude = []string{"name", "password", "id"}
	mapping.Exclude = []string{"private_note"}
	refreshed, err := internal.RefreshedPostgresMappings(cfg.TableMappings, req.Tables)
	require.NoError(t, err)
	require.Equal(t, []string{"name", "id"}, refreshed[0].PostgresInclude)
	require.Equal(t, []string{"private_note"}, refreshed[0].Exclude)
	require.Equal(t, []string{"name", "password", "id"}, mapping.PostgresInclude)

	physical := []string{"id", "name", "private_note", "password"}
	getColumns := func(_ context.Context, table *common.QualifiedTable, exclude, include []string) ([]string, error) {
		require.Equal(t, "user", table.Table)
		require.Empty(t, exclude)
		require.Empty(t, include)
		return physical, nil
	}
	requireInvalidRefresh(t, checkDroppedPostgresColumns(t.Context(), refreshed, req, getColumns))
	physical = physical[:3]
	require.NoError(t, checkDroppedPostgresColumns(t.Context(), refreshed, req, getColumns))

	mapping.PostgresInclude = []string{"password"}
	_, err = internal.RefreshedPostgresMappings(cfg.TableMappings, req.Tables)
	require.ErrorContains(t, err, "empty postgres_include")
}

func TestRefreshSnowflakeSchemaCatalogProjection(t *testing.T) {
	if os.Getenv("PEERDB_CATALOG_HOST") == "" {
		t.Skip("requires a test catalog")
	}
	ctx := t.Context()
	conn, err := pgx.Connect(ctx, internal.GetCatalogConnectionStringFromEnv(ctx))
	require.NoError(t, err)
	defer conn.Close(context.Background())
	_, err = conn.Exec(ctx, "CREATE TEMP TABLE flows (name text PRIMARY KEY, config_proto bytea, updated_at timestamptz)")
	require.NoError(t, err)

	cfg, req, _, _ := snowflakeRefreshFixture()
	cfg.TableMappings[0].PostgresInclude = []string{"id", "password", "name"}
	after, err := internal.RefreshedPostgresMappings(cfg.TableMappings, req.Tables)
	require.NoError(t, err)
	stored := proto.CloneOf(cfg)
	stored.MaxBatchSize = 123
	stored.TableMappings = append(stored.TableMappings, &protos.TableMapping{
		SourceTableIdentifier: "public.other", DestinationTableIdentifier: "raw.other", PostgresInclude: []string{"id", "password"},
	})
	save := func() {
		data, err := proto.Marshal(stored)
		require.NoError(t, err)
		_, err = conn.Exec(ctx, "INSERT INTO flows(name, config_proto) VALUES ($1, $2) ON CONFLICT (name) DO UPDATE SET config_proto=$2", cfg.FlowJobName, data)
		require.NoError(t, err)
	}
	check := func() {
		var data []byte
		require.NoError(t, conn.QueryRow(ctx, "SELECT config_proto FROM flows WHERE name=$1", cfg.FlowJobName).Scan(&data))
		var got protos.FlowConnectionConfigsCore
		require.NoError(t, proto.Unmarshal(data, &got))
		require.True(t, proto.Equal(stored, &got))
	}
	commit := func(failure error) error {
		return pgx.BeginFunc(ctx, conn, func(tx pgx.Tx) error {
			if err := updateSnowflakeRefreshConfig(ctx, tx, req, cfg.TableMappings, after); err != nil {
				return err
			}
			return failure
		})
	}
	save()
	failure := errors.New("schema validation failed")
	require.ErrorIs(t, commit(failure), failure)
	check()
	require.NoError(t, commit(nil))
	stored.TableMappings[0].PostgresInclude = []string{"id", "name"}
	check()
	require.NoError(t, commit(nil), "lost response after commit")
	check()
	stored.TableMappings[0].PostgresInclude = []string{"id", "other"}
	save()
	requireInvalidRefresh(t, commit(nil))
	check()
}

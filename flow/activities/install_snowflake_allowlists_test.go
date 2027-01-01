package activities

import (
	"context"
	"errors"
	"log/slog"
	"os"
	"testing"

	"github.com/jackc/pgx/v5"
	"github.com/stretchr/testify/require"
	"go.temporal.io/sdk/log"
	"google.golang.org/protobuf/proto"

	"github.com/PeerDB-io/peerdb/flow/generated/protos"
	"github.com/PeerDB-io/peerdb/flow/internal"
)

func allowlistFixture() (*protos.FlowConnectionConfigsCore, *protos.InstallSnowflakeAllowlistsRequest, *protos.TableSchema, *protos.TableSchema) {
	cfg, _, cached, _ := snowflakeRefreshFixture()
	cfg.MaxBatchSize = 123
	cfg.TableMappings[0].Exclude = []string{"private"}
	req := &protos.InstallSnowflakeAllowlistsRequest{
		FlowJobName: cfg.FlowJobName, RequestId: "install",
		Tables: []*protos.SnowflakeAllowlist{{
			SourceTableIdentifier: "public.user", DestinationTableIdentifier: "raw.user",
			PostgresInclude: []string{"id", "name", "pending"}, Exclude: []string{"private", "password"},
			UnlistedColumns: []string{"extra"}, PendingColumns: []string{"pending"},
		}},
	}
	old := cached["raw.user"]
	source := proto.CloneOf(old)
	for _, name := range []string{"private", "extra", "pending"} {
		source.Columns = append(source.Columns, &protos.FieldDescription{Name: name, Type: "string"})
	}
	return cfg, req, old, source
}

func TestInstallSnowflakeAllowlistsRefusesDrift(t *testing.T) {
	cfg, req, old, source := allowlistFixture()
	target, err := internal.WithSnowflakeAllowlists(cfg, req)
	require.NoError(t, err)
	require.Empty(t, cfg.TableMappings[0].PostgresInclude)
	require.Equal(t, req.Tables[0].PostgresInclude, target.TableMappings[0].PostgresInclude)
	require.Equal(t, req.Tables[0].Exclude, target.TableMappings[0].Exclude)
	_, err = internal.WithSnowflakeAllowlists(target, req)
	require.NoError(t, err)
	projected, err := projectSnowflakeSchema(req.Tables[0], old, source)
	require.NoError(t, err)
	require.Len(t, old.Columns, 3)
	require.Len(t, projected.Columns, 2)
	require.Equal(t, "name", projected.Columns[1].Name)
	for name, change := range map[string]func(*protos.SnowflakeAllowlist){
		"empty": func(p *protos.SnowflakeAllowlist) { p.PostgresInclude = nil },
		"widen": func(p *protos.SnowflakeAllowlist) { p.PostgresInclude = append(p.PostgresInclude, "private") },
		"remove exclusion": func(p *protos.SnowflakeAllowlist) { p.Exclude = nil },
		"destination": func(p *protos.SnowflakeAllowlist) { p.DestinationTableIdentifier = "other" },
		"duplicate": func(p *protos.SnowflakeAllowlist) { p.UnlistedColumns = []string{"extra", "extra"} },
	} {
		t.Run(name, func(t *testing.T) {
			bad := proto.CloneOf(req)
			change(bad.Tables[0])
			_, err := internal.WithSnowflakeAllowlists(cfg, bad)
			require.Error(t, err)
		})
	}
	target.TableMappings[0].PostgresInclude = []string{"id"}
	_, err = internal.WithSnowflakeAllowlists(target, req)
	require.Error(t, err)
	cfg.TableMappings = append(cfg.TableMappings, &protos.TableMapping{SourceTableIdentifier: "another"})
	_, err = internal.WithSnowflakeAllowlists(cfg, req)
	require.Error(t, err)
	for name, change := range map[string]func(*protos.SnowflakeAllowlist, *protos.TableSchema){
		"cache gap": func(p *protos.SnowflakeAllowlist, _ *protos.TableSchema) { p.PendingColumns = nil },
		"source drift": func(_ *protos.SnowflakeAllowlist, s *protos.TableSchema) { s.Columns[4].Name = "unexpected" },
		"new table": func(_ *protos.SnowflakeAllowlist, s *protos.TableSchema) { s.TableOid++ },
		"type drift": func(_ *protos.SnowflakeAllowlist, s *protos.TableSchema) { s.Columns[2].Type = "int64" },
		"key": func(p *protos.SnowflakeAllowlist, _ *protos.TableSchema) {
			p.PostgresInclude = p.PostgresInclude[1:]
			p.UnlistedColumns = append(p.UnlistedColumns, "id")
		},
	} {
		t.Run(name, func(t *testing.T) {
			p, s := proto.CloneOf(req.Tables[0]), proto.CloneOf(source)
			change(p, s)
			_, err := projectSnowflakeSchema(p, old, s)
			requireInvalidRefresh(t, err)
		})
	}
}

func enumAllowlistFixture() (*protos.FlowConnectionConfigsCore, *protos.InstallSnowflakeAllowlistsRequest, *protos.TableSchema, *protos.TableSchema) {
	cfg, req, old, source := allowlistFixture()
	old.Columns[2] = &protos.FieldDescription{Name: "name", Type: "string", TypeSchemaName: "public", TypeModifier: -1, Nullable: true}
	source.Columns[2] = proto.CloneOf(old.Columns[2])
	source.Columns[2].Type = "enum"
	return cfg, req, old, source
}

func TestInstallSnowflakeAllowlistsEnumDiscovery(t *testing.T) {
	_, req, old, source := enumAllowlistFixture()
	before := proto.CloneOf(old)
	got, err := projectSnowflakeSchema(req.Tables[0], old, source)
	require.NoError(t, err)
	require.True(t, proto.Equal(before, old))
	require.Len(t, got.Columns, 2)
	require.True(t, proto.Equal(got.Columns[1], source.Columns[2]))
	again, err := projectSnowflakeSchema(req.Tables[0], got, source)
	require.NoError(t, err)
	require.True(t, proto.Equal(got, again))

	for name, change := range map[string]func(*protos.FieldDescription, *protos.FieldDescription){
		"reverse":             func(c, s *protos.FieldDescription) { c.Type, s.Type = "enum", "string" },
		"array":               func(c, s *protos.FieldDescription) { c.Type, s.Type = "array_string", "array_enum" },
		"missing namespace":   func(c, s *protos.FieldDescription) { c.TypeSchemaName, s.TypeSchemaName = "", "" },
		"builtin string":      func(c, _ *protos.FieldDescription) { c.TypeSchemaName = "pg_catalog" },
		"changed namespace":   func(_, s *protos.FieldDescription) { s.TypeSchemaName = "other" },
		"changed modifier":    func(c, _ *protos.FieldDescription) { c.TypeModifier = 12 },
		"changed nullability": func(c, _ *protos.FieldDescription) { c.Nullable = false },
		"historical default":  func(c, _ *protos.FieldDescription) { c.DefaultExpr = proto.String("'original'") },
	} {
		t.Run(name, func(t *testing.T) {
			c, s := proto.CloneOf(old), proto.CloneOf(source)
			change(c.Columns[2], s.Columns[2])
			_, err := projectSnowflakeSchema(req.Tables[0], c, s)
			requireInvalidRefresh(t, err)
		})
	}
	t.Run("replica key", func(t *testing.T) {
		c, s := proto.CloneOf(old), proto.CloneOf(source)
		c.PrimaryKeyColumns, s.PrimaryKeyColumns = []string{"name"}, []string{"name"}
		_, err := projectSnowflakeSchema(req.Tables[0], c, s)
		requireInvalidRefresh(t, err)
	})
	t.Run("native postgres type names", func(t *testing.T) {
		c, s := proto.CloneOf(old), proto.CloneOf(source)
		c.System, s.System = protos.TypeSystem_PG, protos.TypeSystem_PG
		_, err := projectSnowflakeSchema(req.Tables[0], c, s)
		requireInvalidRefresh(t, err)
	})
}

func TestInstallSnowflakeAllowlistsTransaction(t *testing.T) {
	if os.Getenv("PEERDB_CATALOG_HOST") == "" {
		t.Skip("requires a test catalog")
	}
	ctx := t.Context()
	conn, err := pgx.Connect(ctx, internal.GetCatalogConnectionStringFromEnv(ctx))
	require.NoError(t, err)
	defer conn.Close(context.Background())
	_, err = conn.Exec(ctx, `CREATE TEMP TABLE flows(name text PRIMARY KEY, status int, config_proto bytea, updated_at timestamptz);
		CREATE TEMP TABLE table_schema_mapping(flow_name text, table_name text, table_schema bytea);
		CREATE TEMP TABLE metadata_last_sync_state(job_name text, sync_batch_id bigint, normalize_batch_id bigint);
		INSERT INTO metadata_last_sync_state VALUES ('app', 42, 41)`)
	require.NoError(t, err)
	cfg, req, old, source := enumAllowlistFixture()
	after, err := internal.WithSnowflakeAllowlists(cfg, req)
	require.NoError(t, err)
	encode := func(m proto.Message) []byte {
		b, err := proto.Marshal(m)
		require.NoError(t, err)
		return b
	}
	_, err = conn.Exec(ctx, "INSERT INTO flows VALUES ('app',$1,$2,now())", protos.FlowStatus_STATUS_PAUSED, encode(cfg))
	require.NoError(t, err)
	_, err = conn.Exec(ctx, "INSERT INTO table_schema_mapping VALUES ('app','raw.user',$1)", encode(old))
	require.NoError(t, err)
	apply := func(failure error) error {
		return pgx.BeginFunc(ctx, conn, func(tx pgx.Tx) error {
			boundary, err := commitSnowflakeAllowlists(ctx, tx, log.NewStructuredLogger(slog.Default()), cfg, after,
				req.Tables, map[string]*protos.TableSchema{"public.user": source})
			if err != nil {
				return err
			}
			require.Equal(t, int64(42), boundary)
			return failure
		})
	}
	check := func(expected *protos.FlowConnectionConfigsCore, columns int, lastType string) {
		var data, schema []byte
		require.NoError(t, conn.QueryRow(ctx, "SELECT config_proto,table_schema FROM flows CROSS JOIN table_schema_mapping").Scan(&data, &schema))
		var config protos.FlowConnectionConfigsCore
		var table protos.TableSchema
		require.NoError(t, proto.Unmarshal(data, &config))
		require.NoError(t, proto.Unmarshal(schema, &table))
		require.True(t, proto.Equal(expected, &config))
		require.Len(t, table.Columns, columns)
		require.Equal(t, lastType, table.Columns[columns-1].Type)
	}
	requireInvalidRefresh(t, apply(nil))
	check(cfg, 3, "string")
	_, err = conn.Exec(ctx, "UPDATE metadata_last_sync_state SET normalize_batch_id=42")
	require.NoError(t, err)
	failure := errors.New("abort")
	require.ErrorIs(t, apply(failure), failure)
	check(cfg, 3, "string")
	require.NoError(t, apply(nil))
	check(after, 2, "enum")
	require.NoError(t, apply(nil), "retry a committed request after lost response")
	check(after, 2, "enum")
	cfg.MaxBatchSize++
	after.MaxBatchSize++
	requireInvalidRefresh(t, apply(nil))
}

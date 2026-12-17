package connpostgres

import (
	"testing"

	"github.com/jackc/pglogrepl"
	"github.com/stretchr/testify/require"

	"github.com/PeerDB-io/peerdb/flow/generated/protos"
	"github.com/PeerDB-io/peerdb/flow/internal"
	"github.com/PeerDB-io/peerdb/flow/model"
	pkg_pg "github.com/PeerDB-io/peerdb/flow/pkg/postgres"
)

func TestPostgresInclude(t *testing.T) {
	ctx := t.Context()
	mapping := &protos.TableMapping{DestinationTableIdentifier: "dst", PostgresInclude: []string{"id"}, Exclude: []string{"old"}}
	filter := model.NewTableFilter(mapping)
	c := &PostgresConnector{logger: internal.LoggerFromCtx(ctx), customTypeMapping: make(map[uint32]pkg_pg.CustomDataType)}
	selected, err := c.GetSelectedColumns(ctx, nil, mapping.Exclude, mapping.PostgresInclude)
	require.NoError(t, err)
	require.Equal(t, []string{"id"}, selected)
	_, err = c.GetSelectedColumns(ctx, nil, []string{"id"}, mapping.PostgresInclude)
	require.Error(t, err)

	p := &PostgresCDCSource{
		PostgresConnector:      c,
		srcTableIDNameMapping:  map[uint32]string{1: "src"},
		tableNameMapping:       map[string]model.NameAndExclude{"src": filter},
		tableNameSchemaMapping: map[string]*protos.TableSchema{"dst": {System: protos.TypeSystem_Q, Columns: []*protos.FieldDescription{{Name: "id", Type: "int32"}}}},
		relationMessageMapping: make(model.RelationMessageMapping),
	}
	rel := &pglogrepl.RelationMessage{RelationID: 1, Columns: []*pglogrepl.RelationMessageColumn{{Name: "old"}, {Name: "id", DataType: 23}, {Name: "future"}}}
	delta, err := processRelationMessage[model.PgItems](ctx, p, 0, rel)
	require.NoError(t, err)
	require.Nil(t, delta)
	tuple := &pglogrepl.TupleData{Columns: []*pglogrepl.TupleDataColumn{{DataType: 't', Data: []byte("old")}, {DataType: 't', Data: []byte("1")}, {DataType: 't', Data: []byte("new")}}}
	for _, tc := range []struct {
		filter model.NameAndExclude
		want   int
	}{{filter, 1}, {model.NewNameAndExclude("dst", mapping.Exclude), 2}} {
		items, _, err := processTuple(pgProcessor{}, p, tuple, rel, tc.filter, nil, "", model.BaseRecord{})
		require.NoError(t, err)
		require.Equal(t, tc.want, items.Len())
		require.Equal(t, []byte("1"), items.GetColumnValue("id"))
	}
}

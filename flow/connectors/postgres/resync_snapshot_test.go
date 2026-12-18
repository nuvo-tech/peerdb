package connpostgres

import (
	"context"
	"fmt"
	"os"
	"strconv"
	"testing"
	"time"

	"github.com/jackc/pglogrepl"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgproto3"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"

	"github.com/PeerDB-io/peerdb/flow/connectors/utils"
	"github.com/PeerDB-io/peerdb/flow/generated/protos"
	"github.com/PeerDB-io/peerdb/flow/internal"
	"github.com/PeerDB-io/peerdb/flow/shared"
)

// Use a disposable local PostgreSQL 14+ database with logical WAL enabled.
// The test creates its own publication, table and persistent replication slot.
func TestResyncSnapshotExistingSlot(t *testing.T) {
	port := os.Getenv("PEERDB_RESYNC_TEST_PORT")
	if port == "" {
		t.Skip("set PEERDB_RESYNC_TEST_PORT to run against local PostgreSQL")
	}
	n, err := strconv.ParseUint(port, 10, 16)
	require.NoError(t, err)
	require.NotZero(t, n)
	ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
	defer cancel()
	dsn := "postgres://postgres@127.0.0.1:" + port + "/peerdb_resync_test?sslmode=disable&passfile=/dev/null"
	db, err := pgx.Connect(ctx, dsn)
	require.NoError(t, err)
	defer db.Close(t.Context())
	c := &PostgresConnector{conn: db, connStr: dsn, Config: &protos.PostgresConfig{}, logger: internal.LoggerFromCtx(ctx)}
	flow := fmt.Sprintf("resync_test_%d", db.PgConn().PID())
	slot := GetDefaultSlotName(flow)
	pub := "pub_" + flow
	exec := func(sql string, args ...any) {
		t.Helper()
		_, err := db.Exec(ctx, sql, args...)
		require.NoError(t, err)
	}
	exec("CREATE TABLE " + flow + " (id integer PRIMARY KEY)")
	defer db.Exec(t.Context(), "DROP TABLE "+flow)
	exec("CREATE PUBLICATION " + pub + " FOR TABLE " + flow)
	defer db.Exec(t.Context(), "DROP PUBLICATION "+pub)
	exec("SELECT pg_create_logical_replication_slot($1, 'pgoutput')", slot)
	waitForRelease := func() {
		t.Helper()
		// Closing the client socket can return before the walsender exits.
		require.Eventually(t, func() bool {
			var idle bool
			return db.QueryRow(t.Context(), "SELECT NOT active FROM pg_replication_slots WHERE slot_name=$1",
				slot).Scan(&idle) == nil && idle
		}, 5*time.Second, 10*time.Millisecond)
	}
	defer func() {
		waitForRelease()
		_, err := db.Exec(t.Context(), "SELECT pg_drop_replication_slot($1)", slot)
		require.NoError(t, err)
	}()

	req := &protos.SetupReplicationInput{
		FlowJobName: flow, TableNameMapping: map[string]string{"public." + flow: flow + "_resync"},
		ClickhouseResync: true, DoInitialSnapshot: true, ExistingPublicationName: pub,
		Env: map[string]string{
			"PEERDB_SKIP_SNAPSHOT_EXPORT":           "false",
			"PEERDB_POSTGRES_WAL_SENDER_TIMEOUT":    "NONE",
			"PEERDB_POSTGRES_ENABLE_FAILOVER_SLOTS": "false",
		},
	}
	for _, change := range []func(*protos.SetupReplicationInput){
		func(r *protos.SetupReplicationInput) { r.ClickhouseResync = false },
		func(r *protos.SetupReplicationInput) { r.ExistingReplicationSlotName = slot },
		func(r *protos.SetupReplicationInput) { r.Env["PEERDB_SKIP_SNAPSHOT_EXPORT"] = "true" },
		func(r *protos.SetupReplicationInput) { r.ExistingPublicationName = pub + "_missing" },
	} {
		invalid := proto.CloneOf(req)
		change(invalid)
		_, err := c.SetupReplication(ctx, shared.CatalogPool{}, invalid)
		require.ErrorIs(t, err, shared.ErrSlotAlreadyExists)
	}

	exec("INSERT INTO " + flow + " VALUES (1)")
	start, err := c.resyncSlotPosition(ctx, slot, 0)
	require.NoError(t, err)
	snapshot, err := c.SetupReplication(ctx, shared.CatalogPool{}, req)
	require.NoError(t, err)
	defer snapshot.Conn.Close(t.Context())
	require.Equal(t, slot, snapshot.SlotName)
	require.NotNil(t, snapshot.ResyncCheckpoint)
	reader, err := pgx.Connect(ctx, dsn)
	require.NoError(t, err)
	defer reader.Close(t.Context())
	tx, err := reader.BeginTx(ctx, pgx.TxOptions{IsoLevel: pgx.RepeatableRead, AccessMode: pgx.ReadOnly})
	require.NoError(t, err)
	_, err = tx.Exec(ctx, "SET TRANSACTION SNAPSHOT "+utils.QuoteLiteral(snapshot.SnapshotName))
	require.NoError(t, err)
	exec("INSERT INTO " + flow + " VALUES (2)")
	var ids []int32
	require.NoError(t, tx.QueryRow(ctx, "SELECT array_agg(id ORDER BY id) FROM "+flow).Scan(&ids))
	require.Equal(t, []int32{1}, ids)
	require.NoError(t, tx.Commit(ctx))

	checkpoint, err := snapshot.ResyncCheckpoint(ctx)
	require.NoError(t, err)
	require.NoError(t, snapshot.Conn.Close(ctx))
	after, err := c.resyncSlotPosition(ctx, slot, 0)
	require.NoError(t, err)
	require.Equal(t, start, after, "snapshot must leave the persistent slot untouched")
	exec("INSERT INTO " + flow + " VALUES (3)")

	c.replConn, _, err = c.CreateReplConn(ctx, req.Env)
	require.NoError(t, err)
	defer c.replConn.Close(t.Context())
	require.NoError(t, c.MaybeStartReplication(ctx, slot, pub, checkpoint, shared.POSTGRES_14))
	_, err = c.SetupReplication(ctx, shared.CatalogPool{}, req)
	require.ErrorIs(t, err, shared.ErrSlotAlreadyExists, "never adopt an active slot")
	// The first standby update acknowledges the catalog offset before CDC
	// has delivered any rows. A crash here must leave a resumable snapshot.
	require.NoError(t, c.replPing(ctx))
	require.Eventually(t, func() bool {
		var lsn string
		return db.QueryRow(ctx, "SELECT confirmed_flush_lsn::text FROM pg_replication_slots WHERE slot_name=$1",
			slot).Scan(&lsn) == nil && lsn == pglogrepl.LSN(checkpoint.ID).String()
	}, 3*time.Second, 10*time.Millisecond)
	require.NoError(t, c.replConn.Close(ctx))
	waitForRelease()
	c.replState = nil
	c.replConn, _, err = c.CreateReplConn(ctx, req.Env)
	require.NoError(t, err)
	defer c.replConn.Close(t.Context())
	require.NoError(t, c.MaybeStartReplication(ctx, slot, pub, checkpoint, shared.POSTGRES_14))
	var changes []string
	for {
		msg, err := c.replConn.PgConn().ReceiveMessage(ctx)
		require.NoError(t, err)
		data, ok := msg.(*pgproto3.CopyData)
		if !ok || data.Data[0] != pglogrepl.XLogDataByteID {
			continue
		}
		xlog, err := pglogrepl.ParseXLogData(data.Data[1:])
		require.NoError(t, err)
		logical, err := pglogrepl.Parse(xlog.WALData)
		require.NoError(t, err)
		if insert, ok := logical.(*pglogrepl.InsertMessage); ok {
			id := string(insert.Tuple.Columns[0].Data)
			changes = append(changes, id)
			if id == "3" {
				break
			}
		}
	}
	require.Equal(t, []string{"2", "3"}, changes, "no replay of 1 and no missing concurrent write")
	require.NoError(t, c.replConn.Close(ctx))
	waitForRelease()

	// Simulate another consumer advancing the slot between clone and startup.
	exec("SELECT count(*) FROM pg_logical_slot_get_binary_changes($1, NULL, NULL, 'proto_version','1','publication_names',$2)", slot, pub)
	_, err = snapshot.ResyncCheckpoint(ctx)
	require.Error(t, err)
	c.replState = nil
	c.replConn, _, err = c.CreateReplConn(ctx, req.Env)
	require.NoError(t, err)
	defer c.replConn.Close(t.Context())
	require.Error(t, c.MaybeStartReplication(ctx, slot, pub, checkpoint, shared.POSTGRES_14))
	require.True(t, c.replConn.IsClosed())
	require.Nil(t, c.replState)
}

package connmetadata

import (
	"math"
	"os"
	"strconv"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/timestamppb"

	"github.com/PeerDB-io/peerdb/flow/generated/protos"
	"github.com/PeerDB-io/peerdb/flow/internal"
	"github.com/PeerDB-io/peerdb/flow/model"
	"github.com/PeerDB-io/peerdb/flow/shared"
)

func TestInitializeResyncCheckpoint(t *testing.T) {
	port := os.Getenv("PEERDB_RESYNC_TEST_PORT")
	if port == "" {
		t.Skip("set PEERDB_RESYNC_TEST_PORT to run against local PostgreSQL")
	}
	parsedPort, err := strconv.ParseUint(port, 10, 16)
	require.NoError(t, err)
	require.NotZero(t, parsedPort)
	ctx := t.Context()
	pool, err := pgxpool.New(ctx, "postgres://postgres@127.0.0.1:"+port+
		"/peerdb_resync_test?sslmode=disable&pool_max_conns=1&search_path=pg_temp&passfile=/dev/null")
	require.NoError(t, err)
	t.Cleanup(pool.Close)
	_, err = pool.Exec(ctx, `
		CREATE TEMP TABLE metadata_last_sync_state (
			job_name text PRIMARY KEY, last_offset bigint NOT NULL, last_text text NOT NULL DEFAULT '',
			sync_batch_id bigint NOT NULL, normalize_batch_id bigint, latest_batch_id_in_raw_table bigint,
			table_batch_id_data jsonb DEFAULT '{}', updated_at timestamptz NOT NULL DEFAULT now()
		)
	`)
	require.NoError(t, err)
	store := NewPostgresMetadataFromCatalog(internal.LoggerFromCtx(ctx), shared.CatalogPool{Pool: pool})
	const job = "resync"
	checkpoint := model.CdcCheckpoint{ID: 99, Text: "snapshot-1"}
	for _, invalid := range []model.CdcCheckpoint{
		{ID: 0, Text: checkpoint.Text}, {ID: -1, Text: checkpoint.Text},
		{ID: math.MaxInt64, Text: checkpoint.Text}, {ID: checkpoint.ID},
	} {
		require.Error(t, store.InitializeResyncCheckpoint(ctx, job, invalid))
	}

	readRow := func(t *testing.T, name string) string {
		t.Helper()
		var row string
		require.NoError(t, pool.QueryRow(ctx,
			`SELECT to_jsonb(s)::text FROM metadata_last_sync_state s WHERE job_name = $1`, name).Scan(&row))
		return row
	}
	require.NoError(t, store.InitializeResyncCheckpoint(ctx, job, checkpoint))
	initial := readRow(t, job)
	require.NoError(t, store.InitializeResyncCheckpoint(ctx, job, checkpoint))
	require.Equal(t, initial, readRow(t, job))
	offset, err := store.GetLastOffset(ctx, job)
	require.NoError(t, err)
	require.Equal(t, checkpoint, offset)
	batchID, err := store.GetLastSyncBatchID(ctx, job)
	require.NoError(t, err)
	require.Zero(t, batchID)

	for _, mutation := range []string{
		"last_offset = 0, last_text = ''", "last_offset = 100", "last_text = 'snapshot-2'",
		"sync_batch_id = 1", "normalize_batch_id = 1", "latest_batch_id_in_raw_table = 1",
		`table_batch_id_data = '{"table": 1}'`,
	} {
		t.Run(mutation, func(t *testing.T) {
			name := t.Name()
			require.NoError(t, store.InitializeResyncCheckpoint(ctx, name, checkpoint))
			_, err := pool.Exec(ctx, `UPDATE metadata_last_sync_state SET `+mutation+` WHERE job_name = $1`, name)
			require.NoError(t, err)
			before := readRow(t, name)
			require.Error(t, store.InitializeResyncCheckpoint(ctx, name, checkpoint))
			require.Equal(t, before, readRow(t, name))
		})
	}
}

func TestOffloadRestoreSensitivePartitionRanges(t *testing.T) {
	const encKeyID = "test_enc_key"
	t.Setenv("PEERDB_CURRENT_ENC_KEY_ID", encKeyID)
	t.Setenv("PEERDB_ENC_KEYS", `[{"id":"`+encKeyID+`","value":"cGVlcmRiX2NpX3Rlc3RfZW5jX2tleV8zMl9ieXRlcyE="}]`)

	ctx := t.Context()
	pool, err := internal.GetCatalogConnectionPoolFromEnv(ctx)
	require.NoError(t, err)

	for _, tc := range []struct {
		name   string
		ranges []*protos.PartitionRange
	}{
		{
			name: "int",
			ranges: []*protos.PartitionRange{
				{Range: &protos.PartitionRange_IntRange{IntRange: &protos.IntPartitionRange{Start: 1, End: 100}}},
				{Range: &protos.PartitionRange_IntRange{IntRange: &protos.IntPartitionRange{Start: 101, End: 200}}},
			},
		},
		{
			name: "timestamp",
			ranges: []*protos.PartitionRange{
				{Range: &protos.PartitionRange_TimestampRange{TimestampRange: &protos.TimestampPartitionRange{
					Start: timestamppb.New(time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)),
					End:   timestamppb.New(time.Date(2026, 6, 30, 23, 59, 59, 0, time.UTC)),
				}}},
				{Range: &protos.PartitionRange_TimestampRange{TimestampRange: &protos.TimestampPartitionRange{
					Start: timestamppb.New(time.Date(2026, 7, 1, 0, 0, 0, 0, time.UTC)),
					End:   timestamppb.New(time.Date(2026, 12, 31, 23, 59, 59, 0, time.UTC)),
				}}},
			},
		},
		{
			name: "string_uuid",
			ranges: []*protos.PartitionRange{
				{Range: &protos.PartitionRange_StringRange{
					StringRange: &protos.StringPartitionRange{Start: uuid.NewString(), End: uuid.NewString()},
				}},
				{Range: &protos.PartitionRange_StringRange{
					StringRange: &protos.StringPartitionRange{Start: uuid.NewString(), End: uuid.NewString(), EndInclusive: true},
				}},
			},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			parentMirrorName := "test_offload_restore_partition_ranges_" + tc.name
			runUUID := uuid.NewString()
			t.Cleanup(func() {
				_, _ = pool.Exec(ctx, `DELETE FROM `+qrepPartitionRangesTableName+` WHERE parent_mirror_name=$1`, parentMirrorName)
			})

			partitions := make([]*protos.QRepPartition, len(tc.ranges))
			expectedRanges := make([]*protos.PartitionRange, len(tc.ranges))
			for i, r := range tc.ranges {
				partitions[i] = &protos.QRepPartition{PartitionId: uuid.NewString(), Range: r}
				expectedRanges[i] = proto.Clone(r).(*protos.PartitionRange)
			}

			require.NoError(t, OffloadPartitionRanges(ctx, pool, parentMirrorName, runUUID, partitions))
			for _, p := range partitions {
				require.Nil(t, p.Range)
				require.True(t, p.RangeOffloaded)
			}

			rows, err := pool.Query(ctx,
				`SELECT enc_key_id, range_payload FROM `+qrepPartitionRangesTableName+` WHERE parent_mirror_name=$1`,
				parentMirrorName)
			require.NoError(t, err)
			results, err := pgx.CollectRows(rows, pgx.RowToStructByPos[struct {
				KeyID   string
				Payload []byte
			}])
			require.NoError(t, err)
			require.Len(t, results, len(partitions))
			for _, res := range results {
				require.Equal(t, encKeyID, res.KeyID)
				require.NotEmpty(t, res.Payload)
				for _, r := range expectedRanges {
					unencrypted, err := proto.Marshal(r)
					require.NoError(t, err)
					require.NotContains(t, string(res.Payload), string(unencrypted))
				}
			}

			require.NoError(t, RestoreOffloadedPartitionRanges(ctx, pool, runUUID, partitions))
			for i, p := range partitions {
				require.Truef(t, proto.Equal(expectedRanges[i], p.Range),
					"partition %d range mismatch after restore: want %v, got %v", i, expectedRanges[i], p.Range)
			}
		})
	}
}

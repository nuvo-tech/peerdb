package connpostgres

import (
	"context"
	"errors"
	"fmt"
	"math"

	"github.com/jackc/pglogrepl"
	"github.com/jackc/pgx/v5"

	"github.com/PeerDB-io/peerdb/flow/model"
	"github.com/PeerDB-io/peerdb/flow/shared"
)

// The first normal CDC checkpoint replaces this tag. Until then a retry must
// start from this exact snapshot on the same source.
const resyncCheckpointPrefix = "pg-resync-v1:"

func resyncTag(source pglogrepl.IdentifySystemResult, slot string, point pglogrepl.LSN) string {
	return fmt.Sprintf("%s%s:%d:%s:%s:%s", resyncCheckpointPrefix, source.SystemID, source.Timeline,
		source.DBName, slot, point)
}

// A managed primary can restore the default slot between teardown and resync.
// Accept only an unused, durable pgoutput slot on this database. Once streaming,
// check the actual owner's PID instead of relying on an earlier idle observation.
func (c *PostgresConnector) resyncSlotPosition(ctx context.Context, slot string, owner uint32) (pglogrepl.LSN, error) {
	var position string
	err := c.conn.QueryRow(ctx, `
		SELECT confirmed_flush_lsn::text
		FROM pg_catalog.pg_replication_slots s
		JOIN pg_catalog.pg_stat_replication_slots stats USING (slot_name)
		WHERE slot_name = $1 AND slot_type = 'logical' AND plugin = 'pgoutput'
		  AND database = current_database() AND NOT pg_is_in_recovery() AND NOT temporary
		  AND NOT two_phase AND wal_status IN ('reserved', 'extended')
		  AND restart_lsn IS NOT NULL AND restart_lsn <= confirmed_flush_lsn
		  AND (($2::int = 0 AND NOT active AND active_pid IS NULL
		                AND stats.total_txns = 0 AND stats.total_bytes = 0)
		    OR ($2::int <> 0 AND active AND active_pid = $2))`, slot, owner).Scan(&position)
	if errors.Is(err, pgx.ErrNoRows) {
		return 0, fmt.Errorf("slot %q is unavailable or unsafe for resync: %w", slot, shared.ErrSlotAlreadyExists)
	}
	if err != nil {
		return 0, fmt.Errorf("inspect resync slot %q: %w", slot, err)
	}
	return pglogrepl.ParseLSN(position)
}

func (c *PostgresConnector) validateResyncCheckpoint(ctx context.Context, source pglogrepl.IdentifySystemResult,
	slot string, owner uint32, checkpoint model.CdcCheckpoint,
) error {
	flush, err := c.resyncSlotPosition(ctx, slot, owner)
	if err != nil {
		return err
	}
	point := pglogrepl.LSN(checkpoint.ID + 1)
	// The first standby update can acknowledge point-1 before the first
	// batch commits. That position is safe to resume after a disconnect.
	if checkpoint.ID <= 0 || flush > point || resyncTag(source, slot, point) != checkpoint.Text {
		return fmt.Errorf("resync source or slot %q changed since snapshot export", slot)
	}
	return nil
}

func (c *PostgresConnector) exportResyncSnapshot(
	ctx context.Context, slot string, env map[string]string,
) (result model.SetupReplicationResult, err error) {
	version, err := c.MajorVersion(ctx)
	if err != nil {
		return result, err
	}
	if version < shared.POSTGRES_14 {
		return result, shared.ErrSlotAlreadyExists
	}
	flush, err := c.resyncSlotPosition(ctx, slot, 0)
	if err != nil {
		return result, err
	}
	conn, _, err := c.CreateReplConn(ctx, env)
	if err != nil {
		return result, err
	}
	defer func() {
		if err != nil {
			conn.Close(ctx)
		}
	}()
	if err = configureSnapshotSlotConnection(ctx, conn); err != nil {
		return result, err
	}
	source, err := pglogrepl.IdentifySystem(ctx, conn.PgConn())
	if err != nil {
		return result, fmt.Errorf("identify snapshot source: %w", err)
	}

	// CREATE_REPLICATION_SLOT provides a consistent snapshot and its exact
	// WAL position together. A plain exported transaction cannot do that.
	// Keep this session idle until all partitions have imported the snapshot.
	temp := fmt.Sprintf("peerdb_snapshot_%d", conn.PgConn().PID())
	snapshot, err := pglogrepl.CreateReplicationSlot(ctx, conn.PgConn(), temp, "pgoutput",
		pglogrepl.CreateReplicationSlotOptions{Temporary: true, Mode: pglogrepl.LogicalReplication})
	if err != nil {
		return result, fmt.Errorf("export temporary resync snapshot: %w", err)
	}
	point, err := pglogrepl.ParseLSN(snapshot.ConsistentPoint)
	if err != nil || snapshot.SnapshotName == "" || point <= 1 || point > math.MaxInt64 || point < flush {
		return result, fmt.Errorf("invalid resync snapshot boundary %q for slot %q", snapshot.ConsistentPoint, slot)
	}
	checkpoint := model.CdcCheckpoint{
		// MaybeStartReplication requests the byte after the stored offset.
		ID:   int64(point) - 1,
		Text: resyncTag(source, slot, point),
	}
	return model.SetupReplicationResult{
		Conn: conn, SlotName: slot, SnapshotName: snapshot.SnapshotName, SupportsTIDScans: true,
		ResyncCheckpoint: func(ctx context.Context) (model.CdcCheckpoint, error) {
			current, err := c.resyncSlotPosition(ctx, slot, 0)
			if err != nil {
				return model.CdcCheckpoint{}, err
			}
			if current != flush {
				return model.CdcCheckpoint{}, fmt.Errorf("slot %q moved during snapshot", slot)
			}
			return checkpoint, nil
		},
	}, nil
}

package activities

import (
	"context"
	"testing"

	"github.com/stretchr/testify/require"
	"go.temporal.io/sdk/activity"
	"go.temporal.io/sdk/testsuite"

	"github.com/PeerDB-io/peerdb/flow/generated/protos"
	"github.com/PeerDB-io/peerdb/flow/model"
)

func TestResyncSetupRetryRetainsExporter(t *testing.T) {
	var suite testsuite.WorkflowTestSuite
	env := suite.NewTestActivityEnvironment()
	retry := func(ctx context.Context) error {
		info := activity.GetInfo(ctx)
		req := &protos.SetupReplicationInput{FlowJobName: "mirror", ClickhouseResync: true}
		output := &protos.SetupReplicationOutput{SlotName: "slot", SnapshotName: "snapshot", RequiresResyncCheckpoint: true}
		closed := 0
		state := SlotSnapshotState{
			runID: info.WorkflowExecution.RunID, activityID: info.ActivityID,
			output:         output,
			connectorClose: func(context.Context) { closed++ },
			resyncCheckpoint: func(context.Context) (model.CdcCheckpoint, error) {
				t.Error("unexpected checkpoint")
				return model.CdcCheckpoint{}, nil
			},
		}
		a := SnapshotActivity{SlotSnapshotStates: map[string]SlotSnapshotState{req.FlowJobName: state}}
		result, err := a.SetupReplication(ctx, req)
		require.NoError(t, err)
		require.Same(t, output, result)
		require.Error(t, a.CommitResyncCheckpoint(ctx, req.FlowJobName, "stale"))
		other := state
		other.activityID += "-different"
		a.SlotSnapshotStates[req.FlowJobName] = other
		_, err = a.SetupReplication(ctx, req)
		require.Error(t, err)
		other.runID += "-different"
		a.SlotSnapshotStates[req.FlowJobName] = other
		require.Error(t, a.CloseSlotKeepAlive(ctx, req.FlowJobName))
		require.Zero(t, closed)
		a.SlotSnapshotStates[req.FlowJobName] = state
		require.NoError(t, a.CloseSlotKeepAlive(ctx, req.FlowJobName))
		require.NoError(t, a.CloseSlotKeepAlive(ctx, req.FlowJobName))
		require.Equal(t, 1, closed)
		return nil
	}
	env.RegisterActivity(retry)
	_, err := env.ExecuteActivity(retry)
	require.NoError(t, err)
}

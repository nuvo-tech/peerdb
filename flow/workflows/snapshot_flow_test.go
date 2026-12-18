package peerflow

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/stretchr/testify/mock"
	"github.com/stretchr/testify/require"
	"go.temporal.io/sdk/activity"
	"go.temporal.io/sdk/converter"
	"go.temporal.io/sdk/temporal"
	"go.temporal.io/sdk/testsuite"
	"go.temporal.io/sdk/worker"
	"go.temporal.io/sdk/workflow"

	"github.com/PeerDB-io/peerdb/flow/generated/protos"
)

func TestSnapshotSetupResync(t *testing.T) {
	for _, tc := range []struct {
		name        string
		slot        string
		lookups     int
		source      protos.DBType
		destination protos.DBType
		resync      bool
		oldHistory  bool
		wantEnabled bool
	}{
		{name: "default slot", resync: true, source: protos.DBType_POSTGRES, destination: protos.DBType_CLICKHOUSE, lookups: 2, wantEnabled: true},
		{name: "other source", resync: true, source: protos.DBType_MYSQL, destination: protos.DBType_CLICKHOUSE, lookups: 2},
		{name: "old history", resync: true, destination: protos.DBType_CLICKHOUSE, oldHistory: true},
		{name: "explicit slot", resync: true, destination: protos.DBType_CLICKHOUSE, slot: "custom_slot"},
		{name: "first snapshot", destination: protos.DBType_CLICKHOUSE},
		{name: "snowflake", resync: true, destination: protos.DBType_SNOWFLAKE, lookups: 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var suite testsuite.WorkflowTestSuite
			env := suite.NewTestWorkflowEnvironment()
			if tc.oldHistory {
				env.OnGetVersion("postgres-clickhouse-resync-slot", workflow.DefaultVersion, 1).
					Return(workflow.DefaultVersion).Once()
			}
			env.OnActivity(snapshot.GetPeerType, mock.Anything, "destination").Return(tc.destination, nil).Maybe()
			env.OnActivity(snapshot.GetPeerType, mock.Anything, "source").Return(tc.source, nil).Maybe()
			env.OnActivity(snapshot.SetupReplication, mock.Anything, mock.MatchedBy(func(in *protos.SetupReplicationInput) bool {
				return in.ClickhouseResync == tc.wantEnabled && in.ExistingReplicationSlotName == tc.slot
			})).Return(&protos.SetupReplicationOutput{}, nil).Once()

			env.ExecuteWorkflow(func(ctx workflow.Context) error {
				execution := SnapshotFlowExecution{
					logger: workflow.GetLogger(ctx),
					config: &protos.FlowConnectionConfigsCore{
						SourceName: "source", DestinationName: "destination", PublicationName: "custom_pub",
						DoInitialSnapshot: true, Resync: tc.resync, ReplicationSlotName: tc.slot,
					},
				}
				_, err := execution.setupReplication(ctx)
				return err
			})
			require.NoError(t, env.GetWorkflowError())
			env.AssertActivityNumberOfCalls(t, "GetPeerType", tc.lookups)
			env.AssertExpectations(t)
		})
	}
}

func TestSnapshotResyncCheckpoint(t *testing.T) {
	for _, tc := range []struct {
		name       string
		required   bool
		cloneErr   error
		commitErr  error
		wantErr    string
		wantEvents []string
	}{
		{name: "success", required: true, wantEvents: []string{"clone", "clone", "commit", "close"}},
		{name: "ordinary slot", wantEvents: []string{"clone", "clone", "close"}},
		{name: "second clone failed", required: true, cloneErr: errors.New("clone failed"),
			wantErr: "clone failed", wantEvents: []string{"clone", "clone", "close"}},
		{
			name: "checkpoint failed", required: true,
			commitErr: temporal.NewNonRetryableApplicationError("commit failed", "test", nil),
			wantErr:   "commit failed", wantEvents: []string{"clone", "clone", "commit", "close"},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var suite testsuite.WorkflowTestSuite
			env := suite.NewTestWorkflowEnvironment()
			env.SetWorkerOptions(worker.Options{EnableSessionWorker: true})
			cfg := &protos.FlowConnectionConfigsCore{
				FlowJobName: "mirror", SourceName: "source", DestinationName: "destination",
				Resync: true, DoInitialSnapshot: true, SnapshotNumTablesInParallel: 2,
				TableMappings: []*protos.TableMapping{
					{SourceTableIdentifier: "public.a", DestinationTableIdentifier: "a_resync"},
					{SourceTableIdentifier: "public.b", DestinationTableIdentifier: "b_resync"},
				},
			}
			// The test environment serializes these listeners on its workflow event loop.
			var events []string
			env.SetOnChildWorkflowCompletedListener(func(*workflow.Info, converter.EncodedValue, error) {
				events = append(events, "clone")
			})
			env.SetOnActivityStartedListener(func(info *activity.Info, _ context.Context, _ converter.EncodedValues) {
				switch info.ActivityType.Name {
				case "CommitResyncCheckpoint":
					events = append(events, "commit")
				case "CloseSlotKeepAlive":
					events = append(events, "close")
				}
			})
			env.OnActivity(snapshot.GetPeerType, mock.Anything, cfg.SourceName).Return(protos.DBType_POSTGRES, nil)
			env.OnActivity(snapshot.GetPeerType, mock.Anything, cfg.DestinationName).Return(protos.DBType_CLICKHOUSE, nil)
			env.OnActivity(snapshot.SetupReplication, mock.Anything, mock.Anything).Return(&protos.SetupReplicationOutput{
				SlotName: "slot", SnapshotName: "exported", RequiresResyncCheckpoint: tc.required,
			}, nil)
			env.OnActivity(snapshot.GetDefaultPartitionKeyForTables, mock.Anything, mock.Anything).
				Return(&protos.GetDefaultPartitionKeyForTablesOutput{}, nil)
			clone := mock.MatchedBy(func(config *protos.QRepConfig) bool { return config.SnapshotName == "exported" })
			env.OnWorkflow(QRepFlowWorkflow, mock.Anything, clone, mock.Anything).Return(nil, nil).Once()
			env.OnWorkflow(QRepFlowWorkflow, mock.Anything, clone, mock.Anything).Return(nil, tc.cloneErr).After(time.Minute).Once()
			env.OnActivity(snapshot.CommitResyncCheckpoint, mock.Anything, cfg.FlowJobName, "exported").
				Return(tc.commitErr).Maybe()
			env.OnActivity(snapshot.CloseSlotKeepAlive, mock.Anything, cfg.FlowJobName).Return(nil).Once()

			env.ExecuteWorkflow(SnapshotFlowWorkflow, cfg)
			if tc.wantErr == "" {
				require.NoError(t, env.GetWorkflowError())
			} else {
				require.ErrorContains(t, env.GetWorkflowError(), tc.wantErr)
			}
			require.Equal(t, tc.wantEvents, events)
			env.AssertExpectations(t)
		})
	}
}

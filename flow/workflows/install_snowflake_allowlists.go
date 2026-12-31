package peerflow

import (
	"fmt"
	"time"

	"go.temporal.io/sdk/temporal"
	"go.temporal.io/sdk/workflow"

	"github.com/PeerDB-io/peerdb/flow/generated/protos"
	"github.com/PeerDB-io/peerdb/flow/internal"
	"github.com/PeerDB-io/peerdb/flow/workflows/cdc_state"
)

const InstallSnowflakeAllowlistsUpdate = "InstallSnowflakeAllowlists"

func registerSnowflakeAllowlists(ctx workflow.Context, cfg *protos.FlowConnectionConfigsCore, state *cdc_state.CDCFlowWorkflowState) error {
	validate := func(req *protos.InstallSnowflakeAllowlistsRequest) error {
		if req == nil || req.FlowJobName != cfg.FlowJobName || req.RequestId == "" || state.SyncFlowOptions == nil {
			return fmt.Errorf("allowlist update requires the exact mirror and request ID")
		}
		return validatePausedSchemaChange(state)
	}
	return workflow.SetUpdateHandlerWithOptions(ctx, InstallSnowflakeAllowlistsUpdate,
		func(ctx workflow.Context, req *protos.InstallSnowflakeAllowlistsRequest) (*protos.InstallSnowflakeAllowlistsResponse, error) {
			if err := validate(req); err != nil {
				return nil, err
			}
			before := updateFlowConfigWithLatestSettings(cfg, state)
			after, err := internal.WithSnowflakeAllowlists(before, req)
			if err != nil {
				return nil, err
			}
			// Share the paused refresh barrier with resume, reconfiguration,
			// column retirement, resync and termination.
			state.SchemaRefreshInProgress = true
			defer func() { state.SchemaRefreshInProgress = false }()
			activityCtx := workflow.WithActivityOptions(ctx, workflow.ActivityOptions{
				ScheduleToCloseTimeout: 5 * time.Minute,
				StartToCloseTimeout:    4 * time.Minute,
				HeartbeatTimeout:       time.Minute,
				WaitForCancellation:    true,
				RetryPolicy:            &temporal.RetryPolicy{InitialInterval: 5 * time.Second, MaximumAttempts: 2},
			})
			var boundary int64
			if err := workflow.ExecuteActivity(activityCtx, flowable.InstallSnowflakeAllowlists, before, req).Get(activityCtx, &boundary); err != nil {
				return nil, err
			}
			cfg.TableMappings = after.TableMappings
			state.SyncFlowOptions.TableMappings = after.TableMappings
			return &protos.InstallSnowflakeAllowlistsResponse{Tables: req.Tables, NormalizedBatchId: boundary}, nil
		}, workflow.UpdateHandlerOptions{Validator: validate})
}

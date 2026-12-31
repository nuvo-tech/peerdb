package cmd

import (
	"context"
	"errors"
	"slices"

	"github.com/google/uuid"
	"go.temporal.io/sdk/client"
	"google.golang.org/protobuf/proto"

	"github.com/PeerDB-io/peerdb/flow/generated/protos"
	"github.com/PeerDB-io/peerdb/flow/internal"
	peerflow "github.com/PeerDB-io/peerdb/flow/workflows"
)

func (h *FlowRequestHandler) InstallSnowflakeAllowlists(
	ctx context.Context, req *protos.InstallSnowflakeAllowlistsRequest,
) (*protos.InstallSnowflakeAllowlistsResponse, APIError) {
	id, err := uuid.Parse(req.GetRequestId())
	if err != nil || id == uuid.Nil || req.FlowJobName == "" || len(req.Tables) == 0 {
		return nil, NewInvalidArgumentApiError(errors.New("mirror, nonzero request UUID and all mappings required"))
	}
	if maintenance, err := internal.PeerDBMaintenanceModeEnabled(ctx, nil); err != nil {
		return nil, NewInternalApiError(err)
	} else if maintenance {
		return nil, NewUnavailableApiError(ErrUnderMaintenance)
	}
	workflowID, err := h.getWorkflowID(ctx, req.FlowJobName)
	if err != nil {
		return nil, AsAPIError(err)
	}
	handle, err := h.temporalClient.UpdateWorkflow(ctx, client.UpdateWorkflowOptions{
		WorkflowID:   workflowID,
		UpdateID:     "install-snowflake-allowlists/" + id.String(),
		UpdateName:   peerflow.InstallSnowflakeAllowlistsUpdate,
		Args:         []interface{}{req},
		WaitForStage: client.WorkflowUpdateStageCompleted,
	})
	if err != nil {
		return nil, AsAPIError(err)
	}
	var receipt protos.InstallSnowflakeAllowlistsResponse
	if err := handle.Get(ctx, &receipt); err != nil {
		return nil, schemaRefreshUpdateError(err)
	}
	// Temporal deduplicates by ID even if the caller changed the policy.
	if receipt.NormalizedBatchId <= 0 || !slices.EqualFunc(req.Tables, receipt.Tables, func(a, b *protos.SnowflakeAllowlist) bool {
		return proto.Equal(a, b)
	}) {
		return nil, NewFailedPreconditionApiError(errors.New("allowlist receipt mismatch, check request UUID"))
	}
	return &receipt, nil
}

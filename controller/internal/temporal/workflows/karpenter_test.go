// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package workflows

import (
	"testing"

	"github.com/google/uuid"
	"github.com/stretchr/testify/mock"
	"github.com/stretchr/testify/require"
	"go.temporal.io/sdk/temporal"
	"go.temporal.io/sdk/testsuite"
	"go.temporal.io/sdk/workflow"

	"github.com/dsx-ai-factory/nvke/controller/internal/temporal/activities"
)

func installKarpenterTestWorkflow(ctx workflow.Context, clusterID uuid.UUID) error {
	return installKarpenter(ctx, clusterID)
}

func removeKarpenterTestWorkflow(ctx workflow.Context, clusterID uuid.UUID) error {
	return removeKarpenter(ctx, clusterID)
}

func TestKarpenterStepsSkipLegacyWorkflowHistory(t *testing.T) {
	for name, step := range map[string]any{
		"install": installKarpenterTestWorkflow,
		"remove":  removeKarpenterTestWorkflow,
	} {
		t.Run(name, func(t *testing.T) {
			suite := &testsuite.WorkflowTestSuite{}
			env := suite.NewTestWorkflowEnvironment()
			env.OnGetVersion(karpenterWorkersChangeID, workflow.DefaultVersion, 1).Return(workflow.DefaultVersion)
			// No activity is registered: scheduling one would fail this replay path.
			env.ExecuteWorkflow(step, uuid.New())
			require.True(t, env.IsWorkflowCompleted())
			require.NoError(t, env.GetWorkflowError())
			env.AssertExpectations(t)
		})
	}
}

func TestInstallKarpenterSchedulesClusterActivity(t *testing.T) {
	suite := &testsuite.WorkflowTestSuite{}
	env := suite.NewTestWorkflowEnvironment()
	clusterID := uuid.New()
	a := &activities.Activities{}
	env.OnActivity(a.InstallKarpenter, mock.Anything, activities.InstallKarpenterInput{
		ClusterID: clusterID, ClusterProvisioningConditionMessage: "Installing NICo Karpenter worker autoscaling",
	}).Return(nil).Once()
	env.ExecuteWorkflow(installKarpenterTestWorkflow, clusterID)
	require.True(t, env.IsWorkflowCompleted())
	require.NoError(t, env.GetWorkflowError())
	env.AssertExpectations(t)
}

func TestTeardownKeepsControlPlaneWhenKarpenterCleanupFails(t *testing.T) {
	suite := &testsuite.WorkflowTestSuite{}
	env := suite.NewTestWorkflowEnvironment()
	clusterID := uuid.New()
	a := &activities.Activities{}
	env.OnRequestCancelExternalWorkflow(mock.Anything, mock.Anything, mock.Anything).Return(nil).Maybe()
	env.OnActivity(a.UpdateClusterConditions, mock.Anything, mock.Anything).Return(nil).Maybe()
	env.OnActivity(a.RemoveKarpenter, mock.Anything, clusterID).
		Return(temporal.NewNonRetryableApplicationError("NICo workers remain", "Test", nil)).Once()
	// Control-plane deletion is deliberately not mocked or registered.
	env.ExecuteWorkflow(TeardownCluster, TeardownClusterInput{ClusterID: clusterID})
	require.True(t, env.IsWorkflowCompleted())
	require.ErrorContains(t, env.GetWorkflowError(), "NICo workers remain")
	env.AssertExpectations(t)
}

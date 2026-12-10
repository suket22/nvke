// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package workflows

import (
	"fmt"
	"time"

	"github.com/google/uuid"
	"go.temporal.io/sdk/temporal"
	"go.temporal.io/sdk/workflow"

	"github.com/dsx-ai-factory/nvke/controller/internal/temporal/activities"
)

const (
	karpenterWorkersChangeID = "karpenter-nico-workers"
)

func karpenterActivityContext(ctx workflow.Context) workflow.Context {
	return workflow.WithActivityOptions(ctx, workflow.ActivityOptions{
		StartToCloseTimeout: time.Minute,
		RetryPolicy: &temporal.RetryPolicy{
			InitialInterval: 5 * time.Second,
			MaximumInterval: time.Minute,
		},
	})
}

func installKarpenter(ctx workflow.Context, clusterID uuid.UUID) error {
	if workflow.GetVersion(ctx, karpenterWorkersChangeID, workflow.DefaultVersion, 1) < 1 {
		return nil
	}
	var a *activities.Activities
	if err := workflow.ExecuteActivity(karpenterActivityContext(ctx), a.InstallKarpenter, activities.InstallKarpenterInput{
		ClusterID: clusterID, ClusterProvisioningConditionMessage: "Installing NICo Karpenter worker autoscaling",
	}).Get(ctx, nil); err != nil {
		return fmt.Errorf("installing Karpenter worker autoscaling: %w", err)
	}
	return nil
}

func removeKarpenter(ctx workflow.Context, clusterID uuid.UUID) error {
	if workflow.GetVersion(ctx, karpenterWorkersChangeID, workflow.DefaultVersion, 1) < 1 {
		return nil
	}
	var a *activities.Activities
	if err := workflow.ExecuteActivity(karpenterActivityContext(ctx), a.RemoveKarpenter, clusterID).Get(ctx, nil); err != nil {
		return fmt.Errorf("removing Karpenter workers before control-plane teardown: %w", err)
	}
	return nil
}

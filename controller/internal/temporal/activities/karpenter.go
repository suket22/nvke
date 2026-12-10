// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package activities

import (
	"context"
	"errors"
	"fmt"

	"github.com/google/uuid"
	"go.temporal.io/sdk/temporal"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	clusterv1 "sigs.k8s.io/cluster-api/api/core/v1beta2"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"github.com/dsx-ai-factory/nvke/controller/internal/db"
	"github.com/dsx-ai-factory/nvke/controller/internal/karpenter"
)

const (
	karpenterInstallationAnnotation = "nvke.nvidia.com/karpenter-installation"
)

// InstallKarpenterInput identifies a cluster that may opt into NICo worker autoscaling.
type InstallKarpenterInput struct {
	ClusterID                           uuid.UUID
	ClusterProvisioningConditionMessage string
}

// InstallKarpenter installs an operator-supplied provider bundle for an opted-in cluster.
// Secrets are read inside the activity and never become workflow inputs or results.
func (a *Activities) InstallKarpenter(ctx context.Context, input InstallKarpenterInput) error {
	wrapper := ActivityStatusConditionUpdateWrapper[struct{}]{
		Message:         input.ClusterProvisioningConditionMessage,
		UpdateCondition: a.clusterProvisioningConditionMessageUpdater(input.ClusterID),
		RenderError:     messageForTemporalError,
		ActivityBody: func() (struct{}, error) {
			return struct{}{}, a.installKarpenter(ctx, input.ClusterID)
		},
	}
	_, err := wrapper.Run(ctx)
	return err
}

func (a *Activities) installKarpenter(ctx context.Context, clusterID uuid.UUID) error {
	cluster, err := a.karpenterCluster(ctx, clusterID)
	if err != nil || cluster.Nico == nil || cluster.Nico.Karpenter == nil {
		return err
	}
	settings := cluster.Nico.Karpenter
	namespace := a.cfg.ManagementNamespaceOrDefault()
	var bundle corev1.ConfigMap
	if err := a.k8sClient.Get(ctx, client.ObjectKey{Namespace: namespace, Name: settings.ManifestConfigMapName}, &bundle); err != nil {
		return fmt.Errorf("reading Karpenter manifest ConfigMap: %w", err)
	}
	var credentials corev1.Secret
	if err := a.k8sClient.Get(ctx, client.ObjectKey{Namespace: namespace, Name: settings.CredentialsSecretName}, &credentials); err != nil {
		return fmt.Errorf("reading Karpenter NICo credentials Secret: %w", err)
	}
	if cluster.Name == "" || credentials.Labels["nvke.nvidia.com/karpenter-cluster-name"] != cluster.Name {
		return errors.New("karpenter NICo credentials Secret must be explicitly labeled for this cluster name")
	}
	if len(credentials.Data["token"]) == 0 {
		return errors.New("karpenter NICo credentials Secret must contain a nonempty token key")
	}
	tenantClient, err := a.tenantClientForCluster(ctx, cluster)
	if err != nil {
		return err
	}
	if err := a.setKarpenterInstallationStarted(ctx, cluster, true); err != nil {
		return err
	}
	if err := ensureKarpenterBootstrap(ctx, tenantClient, clusterID.String()); err != nil {
		return fmt.Errorf("preparing Karpenter worker bootstrap: %w", err)
	}
	if err := ensureKarpenterBootstrapSigned(ctx, tenantClient, clusterID.String()); err != nil {
		return fmt.Errorf("waiting for Karpenter bootstrap discovery: %w", err)
	}
	if err := karpenter.Install(ctx, tenantClient, karpenter.Options{
		ClusterID: clusterID.String(), Bundle: bundle.Data, NICoToken: string(credentials.Data["token"]),
	}); err != nil {
		return fmt.Errorf("installing NICo Karpenter: %w", err)
	}
	return nil
}

// RemoveKarpenter waits for NICo workers to be released before removing their controller.
// It uses persisted cluster intent, so cleanup does not depend on the source bundle remaining available.
func (a *Activities) RemoveKarpenter(ctx context.Context, clusterID uuid.UUID) error {
	cluster, err := a.karpenterCluster(ctx, clusterID)
	if err != nil || cluster.Nico == nil || cluster.Nico.Karpenter == nil {
		return err
	}
	started, err := a.karpenterInstallationStarted(ctx, cluster)
	if err != nil || !started {
		return err
	}
	tenantClient, err := a.tenantClientForCluster(ctx, cluster)
	if err != nil {
		return err
	}
	if err := karpenter.DeleteWorkers(ctx, tenantClient); err != nil {
		return fmt.Errorf("waiting for Karpenter NICo worker deletion: %w", err)
	}
	if err := deleteKarpenterBootstrap(ctx, tenantClient, clusterID.String()); err != nil {
		return fmt.Errorf("removing Karpenter bootstrap credentials: %w", err)
	}
	if err := karpenter.Uninstall(ctx, tenantClient, karpenter.Options{ClusterID: clusterID.String()}); err != nil {
		return fmt.Errorf("removing NICo Karpenter installation: %w", err)
	}
	return a.setKarpenterInstallationStarted(ctx, cluster, false)
}

func (a *Activities) karpenterInstallationStarted(ctx context.Context, cluster db.Cluster) (bool, error) {
	var managed clusterv1.Cluster
	err := a.k8sClient.Get(ctx, client.ObjectKey{Namespace: a.cfg.ManagementNamespaceOrDefault(), Name: cluster.Name}, &managed)
	if apierrors.IsNotFound(err) {
		return false, nil
	}
	if err != nil {
		return false, fmt.Errorf("reading Karpenter installation marker: %w", err)
	}
	return managed.Annotations[karpenterInstallationAnnotation] == cluster.ID.String(), nil
}

func (a *Activities) setKarpenterInstallationStarted(ctx context.Context, cluster db.Cluster, started bool) error {
	var managed clusterv1.Cluster
	if err := a.k8sClient.Get(ctx, client.ObjectKey{Namespace: a.cfg.ManagementNamespaceOrDefault(), Name: cluster.Name}, &managed); err != nil {
		return fmt.Errorf("reading management Cluster for Karpenter installation marker: %w", err)
	}
	before := managed.DeepCopy()
	if started {
		if managed.Annotations == nil {
			managed.Annotations = map[string]string{}
		}
		managed.Annotations[karpenterInstallationAnnotation] = cluster.ID.String()
	} else {
		delete(managed.Annotations, karpenterInstallationAnnotation)
	}
	if err := a.k8sClient.Patch(ctx, &managed, client.MergeFrom(before)); err != nil {
		return fmt.Errorf("recording Karpenter installation state: %w", err)
	}
	return nil
}

func (a *Activities) karpenterCluster(ctx context.Context, clusterID uuid.UUID) (db.Cluster, error) {
	cluster, err := a.db.GetCluster(ctx, clusterID)
	if errors.Is(err, db.ErrNotFound) {
		return db.Cluster{}, temporal.NewNonRetryableApplicationError("cluster not found in database", "db.ErrNotFound", err)
	}
	if err != nil {
		return db.Cluster{}, fmt.Errorf("reading cluster for Karpenter configuration: %w", err)
	}
	return cluster, nil
}

// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package activities

import (
	"context"
	"errors"
	"testing"

	"github.com/google/uuid"
	"github.com/stretchr/testify/mock"
	"github.com/stretchr/testify/require"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"
	clusterv1 "sigs.k8s.io/cluster-api/api/core/v1beta2"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"

	"github.com/dsx-ai-factory/nvke/controller/internal/config"
	"github.com/dsx-ai-factory/nvke/controller/internal/db"
	"github.com/dsx-ai-factory/nvke/controller/internal/karpenter"
	"github.com/dsx-ai-factory/nvke/controller/internal/testutil"
)

func TestKarpenterActivitiesLeaveOrdinaryClustersAlone(t *testing.T) {
	cluster := db.Cluster{ID: uuid.New(), Nico: &db.NicoClusterProvider{}}
	database := &testutil.MockDB{}
	database.On("GetCluster", mock.Anything, cluster.ID).Return(cluster, nil).Twice()
	a := &Activities{db: database}
	// Nil management/tenant clients make any accidental Kubernetes access fail.
	require.NoError(t, a.installKarpenter(context.Background(), cluster.ID))
	require.NoError(t, a.RemoveKarpenter(context.Background(), cluster.ID))
	database.AssertExpectations(t)
}

func TestInstallKarpenterReadsOnlyConfiguredManagementCredentials(t *testing.T) {
	cluster := db.Cluster{ID: uuid.New(), Name: "tenant-cluster", Nico: &db.NicoClusterProvider{Karpenter: &db.KarpenterConfig{
		ManifestConfigMapName: "worker-bundle", CredentialsSecretName: "dedicated-nico",
	}}}
	database := &testutil.MockDB{}
	database.On("GetCluster", mock.Anything, cluster.ID).Return(cluster, nil)
	scheme := runtime.NewScheme()
	require.NoError(t, corev1.AddToScheme(scheme))
	management := fake.NewClientBuilder().WithScheme(scheme).WithObjects(
		&corev1.ConfigMap{ObjectMeta: metav1.ObjectMeta{Namespace: "site-a", Name: "worker-bundle"}},
		&corev1.Secret{ObjectMeta: metav1.ObjectMeta{Namespace: "site-b", Name: "dedicated-nico"}},
	).Build()
	a := &Activities{db: database, k8sClient: management, cfg: config.Config{ManagementNamespace: "site-a"}}
	err := a.installKarpenter(context.Background(), cluster.ID)
	require.ErrorContains(t, err, "reading Karpenter NICo credentials Secret")
	// A same-named Secret in a different site must not satisfy the reference.
	require.NoError(t, management.Create(context.Background(), &corev1.Secret{
		ObjectMeta: metav1.ObjectMeta{Namespace: "site-a", Name: "dedicated-nico"},
	}))
	require.ErrorContains(t, a.installKarpenter(context.Background(), cluster.ID), "explicitly labeled")
	var approved corev1.Secret
	require.NoError(t, management.Get(context.Background(), client.ObjectKey{Namespace: "site-a", Name: "dedicated-nico"}, &approved))
	approved.Labels = map[string]string{"nvke.nvidia.com/karpenter-cluster-name": cluster.Name}
	require.NoError(t, management.Update(context.Background(), &approved))
	require.ErrorContains(t, a.installKarpenter(context.Background(), cluster.ID), "nonempty token key")
}

func TestRemoveKarpenterKeepsControllerAndCredentialsWhileWorkersRemain(t *testing.T) {
	cluster := db.Cluster{ID: uuid.New(), Name: "vm-demo", Nico: &db.NicoClusterProvider{Karpenter: &db.KarpenterConfig{
		ManifestConfigMapName: "removed-bundle", CredentialsSecretName: "removed-source-secret",
	}}}
	database := &testutil.MockDB{}
	database.On("GetCluster", mock.Anything, cluster.ID).Return(cluster, nil).Once()
	scheme := runtime.NewScheme()
	require.NoError(t, corev1.AddToScheme(scheme))
	require.NoError(t, clusterv1.AddToScheme(scheme))
	management := fake.NewClientBuilder().WithScheme(scheme).WithObjects(&clusterv1.Cluster{
		ObjectMeta: metav1.ObjectMeta{Namespace: "site-a", Name: cluster.Name, Annotations: map[string]string{karpenterInstallationAnnotation: cluster.ID.String()}},
	}).Build()
	claim := &unstructured.Unstructured{Object: map[string]any{
		"apiVersion": "karpenter.sh/v1", "kind": "NodeClaim",
		"metadata": map[string]any{"name": "user-created-worker", "finalizers": []any{"karpenter.sh/termination"}},
		"spec":     map[string]any{"nodeClassRef": map[string]any{"group": "karpenter.nico.nvidia.com", "kind": "NICoNodeClass", "name": "user-class"}},
	}}
	namespace := &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: karpenter.Namespace, Labels: map[string]string{karpenter.OwnershipLabel: cluster.ID.String()}}}
	credentials := &corev1.Secret{ObjectMeta: metav1.ObjectMeta{Namespace: karpenter.Namespace, Name: "nico-credentials"}}
	tenantClient := fake.NewClientBuilder().WithScheme(scheme).WithObjects(namespace, credentials, claim).Build()
	a := &Activities{db: database, k8sClient: management, cfg: config.Config{ManagementNamespace: "site-a"}, tenantClientProvider: &fakeTenantClientProvider{tenantClient: tenantClient}}
	// Neither referenced source object exists: cleanup uses the persisted installation marker.
	require.ErrorIs(t, a.RemoveKarpenter(context.Background(), cluster.ID), karpenter.ErrPending)
	require.NoError(t, tenantClient.Get(context.Background(), client.ObjectKey{Name: karpenter.Namespace}, &corev1.Namespace{}))
	require.NoError(t, tenantClient.Get(context.Background(), client.ObjectKeyFromObject(credentials), &corev1.Secret{}))
	remaining := claim.DeepCopy()
	require.NoError(t, tenantClient.Get(context.Background(), client.ObjectKeyFromObject(claim), remaining))
	require.NotNil(t, remaining.GetDeletionTimestamp())
}

func TestRemoveKarpenterSkipsUnavailableTenantWhenInstallationNeverStarted(t *testing.T) {
	cluster := db.Cluster{ID: uuid.New(), Name: "pending-control-plane", Nico: &db.NicoClusterProvider{Karpenter: &db.KarpenterConfig{
		ManifestConfigMapName: "bundle", CredentialsSecretName: "credentials",
	}}}
	database := &testutil.MockDB{}
	database.On("GetCluster", mock.Anything, cluster.ID).Return(cluster, nil).Twice()
	scheme := runtime.NewScheme()
	require.NoError(t, clusterv1.AddToScheme(scheme))
	management := fake.NewClientBuilder().WithScheme(scheme).Build()
	tenant := &fakeTenantClientProvider{err: errors.New("control plane never became reachable")}
	a := &Activities{db: database, k8sClient: management, cfg: config.Config{ManagementNamespace: "site-a"}, tenantClientProvider: tenant}
	// Both an absent scaffold and a scaffold without installation intent must be deletable.
	require.NoError(t, a.RemoveKarpenter(context.Background(), cluster.ID))
	require.NoError(t, management.Create(context.Background(), &clusterv1.Cluster{
		ObjectMeta: metav1.ObjectMeta{Namespace: "site-a", Name: cluster.Name},
	}))
	require.NoError(t, a.RemoveKarpenter(context.Background(), cluster.ID))
	require.Zero(t, tenant.calls)
}

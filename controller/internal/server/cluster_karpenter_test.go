// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package server

import (
	"context"
	"encoding/json"
	"log/slog"
	"strings"
	"testing"

	"github.com/google/uuid"
	"github.com/stretchr/testify/mock"
	"github.com/stretchr/testify/require"

	"github.com/dsx-ai-factory/nvke/controller/api"
	"github.com/dsx-ai-factory/nvke/controller/internal/config"
	"github.com/dsx-ai-factory/nvke/controller/internal/db"
	"github.com/dsx-ai-factory/nvke/controller/internal/testutil"
)

func TestValidateCreateClusterKarpenter(t *testing.T) {
	tests := []struct {
		name    string
		config  *api.KarpenterConfig
		pools   *[]api.NodePoolCreateConfig
		wantErr string
	}{
		{name: "omitted"},
		{name: "valid", config: &api.KarpenterConfig{ManifestConfigMapName: "karpenter.bundle-v1", CredentialsSecretName: "tenant-nico-token"}},
		{name: "empty pools", config: &api.KarpenterConfig{ManifestConfigMapName: "bundle", CredentialsSecretName: "token"}, pools: &[]api.NodePoolCreateConfig{}},
		{name: "missing manifest", config: &api.KarpenterConfig{CredentialsSecretName: "token"}, wantErr: "nico.karpenter.manifestConfigMapName"},
		{name: "missing credentials", config: &api.KarpenterConfig{ManifestConfigMapName: "bundle"}, wantErr: "nico.karpenter.credentialsSecretName"},
		{name: "invalid manifest", config: &api.KarpenterConfig{ManifestConfigMapName: "Bundle", CredentialsSecretName: "token"}, wantErr: "nico.karpenter.manifestConfigMapName"},
		{name: "invalid credentials", config: &api.KarpenterConfig{ManifestConfigMapName: "bundle", CredentialsSecretName: "tenant/token"}, wantErr: "nico.karpenter.credentialsSecretName"},
		{name: "manifest too long", config: &api.KarpenterConfig{ManifestConfigMapName: strings.Repeat("a", 254), CredentialsSecretName: "token"}, wantErr: "nico.karpenter.manifestConfigMapName"},
		{name: "initial workers", config: &api.KarpenterConfig{ManifestConfigMapName: "bundle", CredentialsSecretName: "token"}, pools: &[]api.NodePoolCreateConfig{{Name: "workers"}}, wantErr: "nodePools must be omitted or empty"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			req := validForgeCreateClusterRequest()
			req.ControlPlaneConfig = validForgeControlPlaneConfig()
			req.ControlPlaneConfig.DesiredCount = 1
			req.Nico.Karpenter = tt.config
			req.NodePools = tt.pools
			svc := &clusterService{}
			err := svc.ValidateCreateClusterRequestFields(req)
			if tt.wantErr != "" {
				require.ErrorContains(t, err, tt.wantErr)
				return
			}
			require.NoError(t, err)
		})
	}
}

func TestKarpenterConfigAPIAndPersistenceRoundTrip(t *testing.T) {
	for _, enabled := range []bool{false, true} {
		t.Run(map[bool]string{false: "omitted", true: "enabled"}[enabled], func(t *testing.T) {
			req := validForgeCreateClusterRequest()
			if enabled {
				req.Nico.Karpenter = &api.KarpenterConfig{ManifestConfigMapName: "provider-bundle", CredentialsSecretName: "tenant-credentials"}
			}
			cluster, err := DBClusterFromAPI(req)
			require.NoError(t, err)
			stored, err := json.Marshal(cluster.Nico)
			require.NoError(t, err)
			var persisted db.NicoClusterProvider
			require.NoError(t, json.Unmarshal(stored, &persisted))
			cluster.SetNicoProvider(persisted)
			got := APIClusterFromDB(&cluster)
			require.Equal(t, req.Nico, got.Nico)
			if enabled {
				require.JSONEq(t, `{"manifest_config_map_name":"provider-bundle","credentials_secret_name":"tenant-credentials"}`, string(mustMarshalKarpenterConfig(t, persisted.Karpenter)))
				got.Nico.Karpenter.ManifestConfigMapName = "changed"
				require.Equal(t, "provider-bundle", cluster.Nico.Karpenter.ManifestConfigMapName, "API conversion must not alias stored settings")
			} else {
				require.NotContains(t, string(stored), "karpenter")
			}
		})
	}
}

func mustMarshalKarpenterConfig(t *testing.T, cfg *db.KarpenterConfig) []byte {
	t.Helper()
	encoded, err := json.Marshal(cfg)
	require.NoError(t, err)
	return encoded
}

func TestCreateNodePoolKarpenterRejectsBeforeMutation(t *testing.T) {
	cluster := forgeCluster()
	cluster.ID = uuid.New()
	cluster.Nico.Karpenter = &db.KarpenterConfig{ManifestConfigMapName: "bundle", CredentialsSecretName: "credentials"}
	database := &testutil.MockDB{}
	database.On("GetCluster", mock.Anything, cluster.ID).Return(cluster, nil).Once()
	svc := NewNodePoolService(slog.Default(), database, config.TeleportConfig{}, nil)
	response, err := svc.CreateNodePool(context.Background(), api.CreateNodePoolRequestObject{
		Body: &api.CreateNodePoolRequest{ClusterID: cluster.ID, Name: "workers", DesiredNodeCount: 1},
	})
	require.NoError(t, err)
	badRequest, ok := response.(api.CreateNodePool400JSONResponse)
	require.True(t, ok)
	require.Contains(t, badRequest.Message, "NVKE worker node pools are disabled")
	database.AssertExpectations(t)
	database.AssertNotCalled(t, "RunInTx", mock.Anything, mock.Anything)
}

func TestKarpenterConfigOpenAPISchema(t *testing.T) {
	spec, err := api.GetSwagger()
	require.NoError(t, err)
	schema := spec.Components.Schemas["KarpenterConfig"].Value
	for _, body := range []map[string]any{
		{},
		{"manifestConfigMapName": "bundle"},
		{"manifestConfigMapName": "Bundle", "credentialsSecretName": "token"},
		{"manifestConfigMapName": "bundle", "credentialsSecretName": "token/invalid"},
	} {
		require.Error(t, schema.VisitJSON(body))
	}
	require.NoError(t, schema.VisitJSON(map[string]any{"manifestConfigMapName": "provider.bundle", "credentialsSecretName": "tenant-token"}))
	require.Error(t, spec.Components.Schemas["UpdateClusterRequest"].Value.VisitJSON(map[string]any{
		"nico": map[string]any{"karpenter": map[string]any{"manifestConfigMapName": "changed", "credentialsSecretName": "changed"}},
	}), "installation settings must not become mutable through PATCH")
}

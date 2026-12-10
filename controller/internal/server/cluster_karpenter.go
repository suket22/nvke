// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package server

import (
	"fmt"
	"strings"

	"k8s.io/apimachinery/pkg/util/validation"

	"github.com/dsx-ai-factory/nvke/controller/api"
	"github.com/dsx-ai-factory/nvke/controller/internal/db"
)

func validateCreateKarpenterConfig(req *api.CreateClusterRequest) error {
	cfg := req.Nico.Karpenter
	if cfg == nil {
		return nil
	}
	for _, field := range []struct{ name, value string }{
		{"manifestConfigMapName", cfg.ManifestConfigMapName},
		{"credentialsSecretName", cfg.CredentialsSecretName},
	} {
		if problems := validation.IsDNS1123Subdomain(field.value); len(problems) > 0 {
			return fmt.Errorf("nico.karpenter.%s must be a valid Kubernetes resource name: %s", field.name, strings.Join(problems, "; "))
		}
	}
	if req.NodePools != nil && len(*req.NodePools) > 0 {
		return fmt.Errorf("nodePools must be omitted or empty when nico.karpenter is enabled")
	}
	return nil
}

func apiKarpenterConfigFromDB(cfg *db.KarpenterConfig) *api.KarpenterConfig {
	if cfg == nil {
		return nil
	}
	return &api.KarpenterConfig{
		ManifestConfigMapName: cfg.ManifestConfigMapName,
		CredentialsSecretName: cfg.CredentialsSecretName,
	}
}

func dbKarpenterConfigFromAPI(cfg *api.KarpenterConfig) *db.KarpenterConfig {
	if cfg == nil {
		return nil
	}
	return &db.KarpenterConfig{
		ManifestConfigMapName: cfg.ManifestConfigMapName,
		CredentialsSecretName: cfg.CredentialsSecretName,
	}
}

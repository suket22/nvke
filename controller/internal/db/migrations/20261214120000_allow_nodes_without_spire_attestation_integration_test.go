// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

//go:build integration

package migrations

import (
	"testing"

	"github.com/google/uuid"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"github.com/uptrace/bun"
	"github.com/uptrace/bun/driver/pgdriver"
	"github.com/uptrace/bun/migrate"

	"github.com/dsx-ai-factory/nvke/controller/internal/db"
)

func TestNodesWithoutSpireAttestationFreshSchema(t *testing.T) {
	database := newMigratedDatabase(t.Context(), t)
	assertNodeAttestationProfiles(t, database)
}

func TestNodesWithoutSpireAttestationUpgrade(t *testing.T) {
	ctx := t.Context()
	database := newMigratedDatabase(ctx, t)
	// Recreate the constraints shipped before the fix on the current node schema.
	// The old migration also adds columns, so replaying it would not model an upgrade.
	_, err := database.ExecContext(ctx, `
		ALTER TABLE nodes
			DROP CONSTRAINT nodes_spire_attestation_method_valid,
			DROP CONSTRAINT nodes_spire_attestation_transport_valid,
			ADD CONSTRAINT nodes_spire_attestation_method_valid
				CHECK (spire_attestation_method IN ('tpm', 'joinToken', 'dsxImds')),
			ADD CONSTRAINT nodes_spire_attestation_transport_valid
				CHECK (spire_attestation_method = 'tpm' OR spiffe_enabled)
	`)
	require.NoError(t, err)
	cluster := db.Cluster{ID: uuid.New(), Name: "attestation-upgrade", KubernetesVersion: "1.35.3", ProviderType: db.ProviderTypeNico}
	_, err = database.NewInsert().Model(&cluster).Exec(ctx)
	require.NoError(t, err)
	legacy := db.Node{ID: uuid.New(), ClusterID: cluster.ID, Name: "legacy-node", SpireAttestationMethod: db.SpireAttestationMethodTPM}
	_, err = database.NewInsert().Model(&legacy).Exec(ctx)
	require.NoError(t, err)
	newNode := db.Node{ID: uuid.New(), ClusterID: cluster.ID, Name: "no-spire-node"}
	_, err = database.NewInsert().Model(&newNode).Exec(ctx)
	requireCheckViolation(t, err)

	for _, migration := range migrations.Sorted() {
		if migration.Name != "20261214120000" {
			continue
		}
		migrator := migrate.NewMigrator(database, migrations)
		require.NoError(t, migration.Up(ctx, migrator, &migration))
		_, err = database.NewInsert().Model(&newNode).Exec(ctx)
		require.NoError(t, err)
		var stored db.Node
		require.NoError(t, database.NewSelect().Model(&stored).Where("id = ?", legacy.ID).Scan(ctx))
		assert.Equal(t, db.SpireAttestationMethodTPM, stored.SpireAttestationMethod)
		assert.False(t, stored.SpiffeEnabled)
		assertNodeAttestationProfiles(t, database)
		return
	}
	t.Fatal("nodes without SPIRE attestation migration is not registered")
}

func assertNodeAttestationProfiles(t *testing.T, database *bun.DB) {
	t.Helper()
	cluster := db.Cluster{ID: uuid.New(), Name: "attestation-profiles", KubernetesVersion: "1.35.3", ProviderType: db.ProviderTypeNico}
	_, err := database.NewInsert().Model(&cluster).Exec(t.Context())
	require.NoError(t, err)
	metadata := db.NewNodeAgentSettings(db.NodeAgentTokenSourceMetadataService, "")
	exchange := db.NewNodeAgentSettings(db.NodeAgentTokenSourceTokenExchange, "")
	for _, tc := range []struct {
		name  string
		node  db.Node
		valid bool
	}{
		{name: "plaintext without SPIRE", valid: true},
		{name: "external mTLS without SPIRE", node: db.Node{NodeAgentExternalMTLSEnabled: true}, valid: true},
		{name: "legacy TPM without SPIFFE", node: db.Node{SpireAttestationMethod: db.SpireAttestationMethodTPM}, valid: true},
		{name: "TPM with SPIFFE", node: db.Node{SpiffeEnabled: true, SpireAttestationMethod: db.SpireAttestationMethodTPM}, valid: true},
		{name: "join token with SPIFFE", node: db.Node{SpiffeEnabled: true, SpireAttestationMethod: db.SpireAttestationMethodJoinToken}, valid: true},
		{name: "DSX IMDS with SPIFFE", node: db.Node{SpiffeEnabled: true, SpireAttestationMethod: db.SpireAttestationMethodDSXIMDS}, valid: true},
		{name: "explicit token exchange", node: db.Node{SpiffeEnabled: true, SpireAttestationMethod: db.SpireAttestationMethodJoinToken, NodeAgent: exchange}, valid: true},
		{name: "metadata service with SPIFFE", node: db.Node{SpiffeEnabled: true, NodeAgentTLSJWTEnabled: true, NodeAgentExternalMTLSEnabled: true, NodeAgent: metadata}, valid: true},
		{name: "metadata service without SPIFFE", node: db.Node{NodeAgentTLSJWTEnabled: true, NodeAgentExternalMTLSEnabled: true, NodeAgent: metadata}, valid: true},
		{name: "SPIRE agent needs method", node: db.Node{SpiffeEnabled: true}},
		{name: "token exchange needs method", node: db.Node{SpiffeEnabled: true, NodeAgent: exchange}},
		{name: "join token needs SPIFFE", node: db.Node{SpireAttestationMethod: db.SpireAttestationMethodJoinToken}},
		{name: "DSX IMDS needs SPIFFE", node: db.Node{SpireAttestationMethod: db.SpireAttestationMethodDSXIMDS}},
		{name: "metadata service cannot use join token", node: db.Node{SpiffeEnabled: true, SpireAttestationMethod: db.SpireAttestationMethodJoinToken, NodeAgentTLSJWTEnabled: true, NodeAgentExternalMTLSEnabled: true, NodeAgent: metadata}},
		{name: "metadata service cannot use DSX IMDS", node: db.Node{SpiffeEnabled: true, SpireAttestationMethod: db.SpireAttestationMethodDSXIMDS, NodeAgentTLSJWTEnabled: true, NodeAgentExternalMTLSEnabled: true, NodeAgent: metadata}},
		{name: "metadata service needs TLS JWT", node: db.Node{NodeAgentExternalMTLSEnabled: true, NodeAgent: metadata}},
		{name: "metadata service needs external mTLS", node: db.Node{SpiffeEnabled: true, NodeAgentTLSJWTEnabled: true, NodeAgent: metadata}},
		{name: "TLS JWT needs transport", node: db.Node{NodeAgentTLSJWTEnabled: true}},
		{name: "unknown method", node: db.Node{SpiffeEnabled: true, SpireAttestationMethod: "unknown"}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			node := tc.node
			node.ID, node.ClusterID, node.Name = uuid.New(), cluster.ID, uuid.NewString()
			require.Equal(t, tc.valid, node.ValidateSecurityProfile() == nil, "fixture must match the node model")
			_, err := database.NewInsert().Model(&node).Exec(t.Context())
			if !tc.valid {
				requireCheckViolation(t, err)
				return
			}
			require.NoError(t, err)
			var stored db.Node
			require.NoError(t, database.NewSelect().Model(&stored).Where("id = ?", node.ID).Scan(t.Context()))
			assert.Equal(t, node.SpireAttestationMethod, stored.SpireAttestationMethod)
		})
	}
}

func requireCheckViolation(t *testing.T, err error) {
	t.Helper()
	var postgresError pgdriver.Error
	require.ErrorAs(t, err, &postgresError)
	require.Equal(t, "23514", postgresError.Field('C'))
}

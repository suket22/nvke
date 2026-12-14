// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package migrations

import (
	"context"
	"fmt"

	"github.com/uptrace/bun"
)

//nolint:gochecknoinits // Bun registers migrations at package initialization.
func init() {
	migrations.MustRegister(allowNodesWithoutSpireAttestation, func(context.Context, *bun.DB) error {
		return fmt.Errorf("down migration not supported")
	})
}

func allowNodesWithoutSpireAttestation(ctx context.Context, database *bun.DB) error {
	// No SPIRE agent means no attestation method. TPM remains accepted on legacy
	// records, including nodes whose SPIFFE transport was disabled.
	_, err := database.ExecContext(ctx, `
		ALTER TABLE nodes
			DROP CONSTRAINT nodes_spire_attestation_method_valid,
			DROP CONSTRAINT nodes_spire_attestation_transport_valid,
			ADD CONSTRAINT nodes_spire_attestation_method_valid
				CHECK (spire_attestation_method IN ('', 'tpm', 'joinToken', 'dsxImds')),
			ADD CONSTRAINT nodes_spire_attestation_transport_valid CHECK (
				spire_attestation_method = 'tpm'
				OR (
					spire_attestation_method IN ('joinToken', 'dsxImds')
					AND spiffe_enabled
					AND COALESCE(node_agent #> '{authentication,tls_jwt,metadata_service}', 'null'::jsonb) = 'null'::jsonb
				)
				OR (
					spire_attestation_method = ''
					AND (
						(NOT spiffe_enabled AND COALESCE(node_agent #> '{authentication,tls_jwt,metadata_service}', 'null'::jsonb) = 'null'::jsonb)
						OR (
							COALESCE(node_agent #> '{authentication,tls_jwt,metadata_service}', 'null'::jsonb) <> 'null'::jsonb
							AND node_agent_tls_jwt_enabled AND node_agent_external_mtls_enabled
						)
					)
				)
			)
	`)
	if err != nil {
		return fmt.Errorf("allow nodes without SPIRE attestation: %w", err)
	}
	return nil
}

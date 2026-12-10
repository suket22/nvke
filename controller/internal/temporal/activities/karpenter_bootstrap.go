// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package activities

import (
	"bytes"
	"context"
	"crypto/rand"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"maps"
	"net"
	"net/url"
	"strings"

	"github.com/google/uuid"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/tools/clientcmd"
	clientcmdapi "k8s.io/client-go/tools/clientcmd/api"
	certutil "k8s.io/client-go/util/cert"
	ctrlclient "sigs.k8s.io/controller-runtime/pkg/client"
)

const (
	karpenterBootstrapNamespace    = "karpenter"
	karpenterBootstrapSecretName   = "worker-bootstrap"
	karpenterBootstrapClusterLabel = "nvke.nvidia.com/karpenter-cluster"
	karpenterBootstrapGroup        = "system:bootstrappers:kubeadm:default-node-token"
)

// ensureKarpenterBootstrap publishes worker join credentials for the opted-in
// proof of concept. Its bootstrap token deliberately has no expiration so a
// paused demonstration can resume without credential rotation. Cluster teardown
// must call deleteKarpenterBootstrap to revoke it. This helper grants no RBAC or
// CSR approval permissions; the workload cluster's existing bootstrap policy
// must authorize the standard kubeadm bootstrap group.
func ensureKarpenterBootstrap(ctx context.Context, tenantClient ctrlclient.Client, clusterID string) error {
	if err := validateKarpenterBootstrapClusterID(clusterID); err != nil {
		return err
	}
	endpoint, caHash, err := karpenterBootstrapDiscovery(ctx, tenantClient)
	if err != nil {
		return err
	}
	if err := ensureKarpenterBootstrapNamespace(ctx, tenantClient, clusterID); err != nil {
		return err
	}
	workerKey := types.NamespacedName{Namespace: karpenterBootstrapNamespace, Name: karpenterBootstrapSecretName}
	workerSecret, err := ownedKarpenterBootstrapSecret(ctx, tenantClient, workerKey, clusterID)
	if err != nil && !apierrors.IsNotFound(err) {
		return err
	}
	token, err := ensureKarpenterBootstrapToken(ctx, tenantClient, clusterID)
	if err != nil {
		return err
	}
	data := map[string][]byte{"endpoint": []byte(endpoint), "token": []byte(token), "caCertHash": []byte(caHash)}
	if workerSecret != nil {
		if workerSecret.Type != corev1.SecretTypeOpaque {
			return errors.New("owned Karpenter worker bootstrap Secret has an unexpected type")
		}
		if maps.EqualFunc(workerSecret.Data, data, bytes.Equal) {
			return nil
		}
		workerSecret.Data = data
		if err := tenantClient.Update(ctx, workerSecret); err != nil {
			return fmt.Errorf("updating Karpenter worker bootstrap Secret: %w", err)
		}
		return nil
	}
	workerSecret = &corev1.Secret{
		ObjectMeta: metav1.ObjectMeta{Name: workerKey.Name, Namespace: workerKey.Namespace, Labels: karpenterBootstrapLabels(clusterID)},
		Type:       corev1.SecretTypeOpaque,
		Data:       data,
	}
	if err := tenantClient.Create(ctx, workerSecret); err != nil {
		// A concurrent retry may have completed the same owned Secret. Re-read on
		// the next activity attempt, without changing the persistent token.
		return fmt.Errorf("creating Karpenter worker bootstrap Secret: %w", err)
	}
	return nil
}

func validateKarpenterBootstrapClusterID(clusterID string) error {
	id, err := uuid.Parse(clusterID)
	if err != nil || id == uuid.Nil || id.String() != clusterID {
		return errors.New("karpenter bootstrap requires a canonical nonzero cluster UUID")
	}
	return nil
}

func karpenterBootstrapLabels(clusterID string) map[string]string {
	return map[string]string{karpenterBootstrapClusterLabel: clusterID}
}

func ensureKarpenterBootstrapNamespace(ctx context.Context, tenantClient ctrlclient.Client, clusterID string) error {
	namespace := &corev1.Namespace{}
	key := types.NamespacedName{Name: karpenterBootstrapNamespace}
	err := tenantClient.Get(ctx, key, namespace)
	if apierrors.IsNotFound(err) {
		namespace = &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: key.Name, Labels: karpenterBootstrapLabels(clusterID)}}
		if err := tenantClient.Create(ctx, namespace); err != nil && !apierrors.IsAlreadyExists(err) {
			return fmt.Errorf("creating Karpenter namespace: %w", err)
		}
		if err := tenantClient.Get(ctx, key, namespace); err != nil {
			return fmt.Errorf("reading Karpenter namespace after create: %w", err)
		}
	} else if err != nil {
		return fmt.Errorf("reading Karpenter namespace: %w", err)
	}
	if namespace.Labels[karpenterBootstrapClusterLabel] != clusterID {
		return errors.New("refusing Karpenter namespace owned by another cluster or without an ownership label")
	}
	return nil
}

func karpenterBootstrapTokenID(clusterID string) string {
	digest := sha256.Sum256([]byte(clusterID))
	return hex.EncodeToString(digest[:3])
}

func karpenterBootstrapTokenKey(clusterID string) types.NamespacedName {
	return types.NamespacedName{Namespace: metav1.NamespaceSystem, Name: "bootstrap-token-" + karpenterBootstrapTokenID(clusterID)}
}

// ensureKarpenterBootstrapSigned waits for kube-controller-manager's bootstrap
// signer to publish this token's cluster-info signature before workers can start.
// It grants no bootstrap permissions and changes no discovery or CA material.
func ensureKarpenterBootstrapSigned(ctx context.Context, tenantClient ctrlclient.Client, clusterID string) error {
	if err := validateKarpenterBootstrapClusterID(clusterID); err != nil {
		return err
	}
	info := &corev1.ConfigMap{}
	if err := tenantClient.Get(ctx, types.NamespacedName{Namespace: metav1.NamespacePublic, Name: "cluster-info"}, info); err != nil {
		return fmt.Errorf("reading bootstrap signer readiness for Karpenter: %w", err)
	}
	if strings.TrimSpace(info.Data["jws-kubeconfig-"+karpenterBootstrapTokenID(clusterID)]) == "" {
		return errors.New("waiting for the Karpenter bootstrap token's cluster-info JWS signature")
	}
	return nil
}

func ownedKarpenterBootstrapSecret(ctx context.Context, tenantClient ctrlclient.Client, key types.NamespacedName, clusterID string) (*corev1.Secret, error) {
	secret := &corev1.Secret{}
	if err := tenantClient.Get(ctx, key, secret); err != nil {
		return nil, fmt.Errorf("reading Karpenter bootstrap Secret %s: %w", key, err)
	}
	if secret.Labels[karpenterBootstrapClusterLabel] != clusterID {
		return nil, fmt.Errorf("refusing foreign or unlabeled Karpenter bootstrap Secret %s", key)
	}
	return secret, nil
}

func ensureKarpenterBootstrapToken(ctx context.Context, tenantClient ctrlclient.Client, clusterID string) (string, error) {
	key := karpenterBootstrapTokenKey(clusterID)
	secret, err := ownedKarpenterBootstrapSecret(ctx, tenantClient, key, clusterID)
	if err != nil && !apierrors.IsNotFound(err) {
		return "", err
	}
	if secret == nil {
		material := make([]byte, 8)
		if _, err := rand.Read(material); err != nil {
			return "", fmt.Errorf("generating Karpenter bootstrap credential: %w", err)
		}
		secret = &corev1.Secret{
			ObjectMeta: metav1.ObjectMeta{Name: key.Name, Namespace: key.Namespace, Labels: karpenterBootstrapLabels(clusterID)},
			Type:       corev1.SecretTypeBootstrapToken,
			Data: map[string][]byte{
				"token-id":                       []byte(karpenterBootstrapTokenID(clusterID)),
				"token-secret":                   []byte(hex.EncodeToString(material)),
				"usage-bootstrap-authentication": []byte("true"),
				"usage-bootstrap-signing":        []byte("true"),
				"auth-extra-groups":              []byte(karpenterBootstrapGroup),
			},
		}
		if err := tenantClient.Create(ctx, secret); err != nil && !apierrors.IsAlreadyExists(err) {
			return "", fmt.Errorf("creating Karpenter bootstrap token Secret: %w", err)
		}
		secret, err = ownedKarpenterBootstrapSecret(ctx, tenantClient, key, clusterID)
		if err != nil {
			return "", err
		}
	}
	if secret == nil || !validKarpenterBootstrapToken(secret, clusterID) {
		return "", errors.New("owned Karpenter bootstrap token Secret is incomplete or incompatible")
	}
	return string(secret.Data["token-id"]) + "." + string(secret.Data["token-secret"]), nil
}

func validKarpenterBootstrapToken(secret *corev1.Secret, clusterID string) bool {
	material, err := hex.DecodeString(string(secret.Data["token-secret"]))
	return err == nil && len(material) == 8 && len(secret.Data["token-secret"]) == 16 &&
		secret.Type == corev1.SecretTypeBootstrapToken &&
		string(secret.Data["token-id"]) == karpenterBootstrapTokenID(clusterID) &&
		string(secret.Data["usage-bootstrap-authentication"]) == "true" &&
		string(secret.Data["usage-bootstrap-signing"]) == "true" &&
		string(secret.Data["auth-extra-groups"]) == karpenterBootstrapGroup &&
		len(secret.Data["expiration"]) == 0
}

func karpenterBootstrapDiscovery(ctx context.Context, tenantClient ctrlclient.Client) (string, string, error) {
	info := &corev1.ConfigMap{}
	if err := tenantClient.Get(ctx, types.NamespacedName{Namespace: metav1.NamespacePublic, Name: "cluster-info"}, info); err != nil {
		return "", "", fmt.Errorf("reading public cluster-info for Karpenter: %w", err)
	}
	config, err := clientcmd.Load([]byte(info.Data["kubeconfig"]))
	if err != nil {
		return "", "", fmt.Errorf("parsing public cluster-info kubeconfig: %w", err)
	}
	cluster, err := karpenterBootstrapCluster(config)
	if err != nil {
		return "", "", err
	}
	endpoint, err := url.Parse(cluster.Server)
	if err != nil || endpoint.Scheme != "https" || endpoint.Host == "" || endpoint.User != nil ||
		(endpoint.Path != "" && endpoint.Path != "/") || endpoint.RawQuery != "" || endpoint.Fragment != "" {
		return "", "", errors.New("public cluster-info must contain an HTTPS API endpoint without credentials, query or path")
	}
	certificates, err := certutil.ParseCertsPEM(cluster.CertificateAuthorityData)
	if err != nil || len(certificates) == 0 || !certificates[0].IsCA {
		return "", "", errors.New("public cluster-info must contain a PEM-encoded certificate authority")
	}
	digest := sha256.Sum256(certificates[0].RawSubjectPublicKeyInfo)
	address := endpoint.Host
	if endpoint.Port() == "" {
		address = net.JoinHostPort(endpoint.Hostname(), "443")
	}
	return address, "sha256:" + hex.EncodeToString(digest[:]), nil
}

func karpenterBootstrapCluster(config *clientcmdapi.Config) (*clientcmdapi.Cluster, error) {
	if clusterContext, ok := config.Contexts[config.CurrentContext]; ok && clusterContext != nil {
		if cluster, ok := config.Clusters[clusterContext.Cluster]; ok && cluster != nil {
			return cluster, nil
		}
	}
	if len(config.Clusters) == 1 {
		for _, cluster := range config.Clusters {
			if cluster != nil {
				return cluster, nil
			}
		}
	}
	return nil, errors.New("public cluster-info must identify one Kubernetes cluster")
}

// deleteKarpenterBootstrap revokes this cluster's persistent POC bootstrap token
// and removes its worker Secret. The installer retains ownership of Namespace
// deletion. Foreign resources are rejected before any credential is deleted.
func deleteKarpenterBootstrap(ctx context.Context, tenantClient ctrlclient.Client, clusterID string) error {
	if err := validateKarpenterBootstrapClusterID(clusterID); err != nil {
		return err
	}
	namespace := &corev1.Namespace{}
	if err := tenantClient.Get(ctx, types.NamespacedName{Name: karpenterBootstrapNamespace}, namespace); err != nil {
		if !apierrors.IsNotFound(err) {
			return fmt.Errorf("reading Karpenter namespace before credential cleanup: %w", err)
		}
	} else if namespace.Labels[karpenterBootstrapClusterLabel] != clusterID {
		return errors.New("refusing credential cleanup in a foreign or unlabeled Karpenter namespace")
	}
	keys := []types.NamespacedName{karpenterBootstrapTokenKey(clusterID), {Namespace: karpenterBootstrapNamespace, Name: karpenterBootstrapSecretName}}
	secrets := make([]*corev1.Secret, 0, len(keys))
	for _, key := range keys {
		secret, err := ownedKarpenterBootstrapSecret(ctx, tenantClient, key, clusterID)
		if apierrors.IsNotFound(err) {
			continue
		}
		if err != nil {
			return err
		}
		secrets = append(secrets, secret)
	}
	for _, secret := range secrets {
		preconditions := ctrlclient.Preconditions{UID: &secret.UID, ResourceVersion: &secret.ResourceVersion}
		if err := tenantClient.Delete(ctx, secret, preconditions); err != nil && !apierrors.IsNotFound(err) {
			return fmt.Errorf("deleting owned Karpenter bootstrap Secret %s/%s: %w", secret.Namespace, secret.Name, err)
		}
	}
	return nil
}

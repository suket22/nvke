// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package activities

import (
	"bytes"
	"context"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/sha256"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/hex"
	"encoding/pem"
	"errors"
	"math/big"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/tools/clientcmd"
	clientcmdapi "k8s.io/client-go/tools/clientcmd/api"
	ctrlclient "sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
)

func karpenterBootstrapTestClient(t *testing.T) (ctrlclient.Client, string, *x509.Certificate) {
	t.Helper()
	privateKey, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	require.NoError(t, err)
	template := &x509.Certificate{
		SerialNumber: big.NewInt(1), Subject: pkix.Name{CommonName: "bootstrap-test-ca"},
		NotBefore: time.Now().Add(-time.Hour), NotAfter: time.Now().Add(time.Hour),
		KeyUsage: x509.KeyUsageCertSign, IsCA: true, BasicConstraintsValid: true,
	}
	der, err := x509.CreateCertificate(rand.Reader, template, template, &privateKey.PublicKey, privateKey)
	require.NoError(t, err)
	certificate, err := x509.ParseCertificate(der)
	require.NoError(t, err)
	config := clientcmdapi.Config{Clusters: map[string]*clientcmdapi.Cluster{
		"": {Server: "https://api.example.test:6443", CertificateAuthorityData: pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: der})},
	}}
	data, err := clientcmd.Write(config)
	require.NoError(t, err)
	scheme := runtime.NewScheme()
	require.NoError(t, corev1.AddToScheme(scheme))
	client := fake.NewClientBuilder().WithScheme(scheme).WithObjects(&corev1.ConfigMap{
		ObjectMeta: metav1.ObjectMeta{Name: "cluster-info", Namespace: metav1.NamespacePublic},
		Data:       map[string]string{"kubeconfig": string(data)},
	}).Build()
	return client, uuid.NewString(), certificate
}

func karpenterWorkerBootstrapTestSecret(t *testing.T, client ctrlclient.Client) *corev1.Secret {
	t.Helper()
	secret := &corev1.Secret{}
	err := client.Get(context.Background(), types.NamespacedName{Namespace: karpenterBootstrapNamespace, Name: karpenterBootstrapSecretName}, secret)
	require.NoError(t, err)
	return secret
}

func TestKarpenterBootstrapPersistsTokenAndPinsCA(t *testing.T) {
	ctx := context.Background()
	client, clusterID, certificate := karpenterBootstrapTestClient(t)
	require.NoError(t, ensureKarpenterBootstrap(ctx, client, clusterID))
	worker := karpenterWorkerBootstrapTestSecret(t, client)
	require.Equal(t, "api.example.test:6443", string(worker.Data["endpoint"]))
	spkiHash := sha256.Sum256(certificate.RawSubjectPublicKeyInfo)
	certificateHash := sha256.Sum256(certificate.Raw)
	require.Equal(t, "sha256:"+hex.EncodeToString(spkiHash[:]), string(worker.Data["caCertHash"]))
	require.NotEqual(t, "sha256:"+hex.EncodeToString(certificateHash[:]), string(worker.Data["caCertHash"]))
	require.Equal(t, corev1.SecretTypeOpaque, worker.Type)
	require.Equal(t, clusterID, worker.Labels[karpenterBootstrapClusterLabel])
	namespace := &corev1.Namespace{}
	require.NoError(t, client.Get(ctx, types.NamespacedName{Name: karpenterBootstrapNamespace}, namespace))
	require.Equal(t, clusterID, namespace.Labels[karpenterBootstrapClusterLabel])
	bootstrap := &corev1.Secret{}
	require.NoError(t, client.Get(ctx, karpenterBootstrapTokenKey(clusterID), bootstrap))
	require.True(t, validKarpenterBootstrapToken(bootstrap, clusterID), "bootstrap credential must follow the standard token contract")
	require.Empty(t, bootstrap.Data["expiration"], "the POC token deliberately persists until explicit cleanup")
	expectedToken := append(append(bytes.Clone(bootstrap.Data["token-id"]), '.'), bootstrap.Data["token-secret"]...)
	require.True(t, bytes.Equal(expectedToken, worker.Data["token"]), "worker and authenticator credentials must agree")

	require.NoError(t, ensureKarpenterBootstrap(ctx, client, clusterID))
	retried := karpenterWorkerBootstrapTestSecret(t, client)
	require.True(t, bytes.Equal(worker.Data["token"], retried.Data["token"]), "a retry must not rotate credentials")
	require.Equal(t, worker.ResourceVersion, retried.ResourceVersion, "an unchanged retry must not rewrite the Secret")
}

type karpenterBootstrapFailingClient struct {
	ctrlclient.Client
	failWorkerCreate bool
}

func (c *karpenterBootstrapFailingClient) Create(ctx context.Context, object ctrlclient.Object, options ...ctrlclient.CreateOption) error {
	if secret, ok := object.(*corev1.Secret); ok && secret.Namespace == karpenterBootstrapNamespace && c.failWorkerCreate {
		c.failWorkerCreate = false
		return errors.New("simulated interrupted worker Secret publication")
	}
	return c.Client.Create(ctx, object, options...)
}

func TestKarpenterBootstrapResumesAfterPartialPublication(t *testing.T) {
	ctx := context.Background()
	client, clusterID, _ := karpenterBootstrapTestClient(t)
	failing := &karpenterBootstrapFailingClient{Client: client, failWorkerCreate: true}
	require.Error(t, ensureKarpenterBootstrap(ctx, failing, clusterID))
	bootstrap := &corev1.Secret{}
	require.NoError(t, client.Get(ctx, karpenterBootstrapTokenKey(clusterID), bootstrap))
	before := bytes.Clone(bootstrap.Data["token-secret"])
	require.NoError(t, ensureKarpenterBootstrap(ctx, failing, clusterID))
	require.NoError(t, client.Get(ctx, karpenterBootstrapTokenKey(clusterID), bootstrap))
	require.True(t, bytes.Equal(before, bootstrap.Data["token-secret"]), "resume must reuse the already-persisted credential")
	worker := karpenterWorkerBootstrapTestSecret(t, client)
	require.True(t, bytes.HasSuffix(worker.Data["token"], before), "published credential must reuse the original token")
}

func TestKarpenterBootstrapWaitsForItsOwnClusterInfoSignature(t *testing.T) {
	ctx := context.Background()
	client, clusterID, _ := karpenterBootstrapTestClient(t)
	require.NoError(t, ensureKarpenterBootstrap(ctx, client, clusterID))
	require.Error(t, ensureKarpenterBootstrapSigned(ctx, client, clusterID))
	info := &corev1.ConfigMap{}
	require.NoError(t, client.Get(ctx, types.NamespacedName{Namespace: metav1.NamespacePublic, Name: "cluster-info"}, info))
	info.Data["jws-kubeconfig-"+karpenterBootstrapTokenID(uuid.NewString())] = "public-test-signature"
	require.NoError(t, client.Update(ctx, info))
	require.Error(t, ensureKarpenterBootstrapSigned(ctx, client, clusterID), "another token's signature is insufficient")
	info.Data["jws-kubeconfig-"+karpenterBootstrapTokenID(clusterID)] = "public-test-signature"
	require.NoError(t, client.Update(ctx, info))
	require.NoError(t, ensureKarpenterBootstrapSigned(ctx, client, clusterID))
}

func TestKarpenterBootstrapRefreshesDiscoveryWithoutRotatingToken(t *testing.T) {
	ctx := context.Background()
	client, clusterID, _ := karpenterBootstrapTestClient(t)
	require.NoError(t, ensureKarpenterBootstrap(ctx, client, clusterID))
	before := karpenterWorkerBootstrapTestSecret(t, client)
	info := &corev1.ConfigMap{}
	require.NoError(t, client.Get(ctx, types.NamespacedName{Namespace: metav1.NamespacePublic, Name: "cluster-info"}, info))
	config, err := clientcmd.Load([]byte(info.Data["kubeconfig"]))
	require.NoError(t, err)
	config.Clusters[""].Server = "https://new-api.example.test:7443"
	data, err := clientcmd.Write(*config)
	require.NoError(t, err)
	info.Data["kubeconfig"] = string(data)
	require.NoError(t, client.Update(ctx, info))
	require.NoError(t, ensureKarpenterBootstrap(ctx, client, clusterID))
	after := karpenterWorkerBootstrapTestSecret(t, client)
	require.Equal(t, "new-api.example.test:7443", string(after.Data["endpoint"]))
	require.True(t, bytes.Equal(before.Data["token"], after.Data["token"]), "discovery updates must not rotate credentials")
}

func TestKarpenterBootstrapRejectsForeignResources(t *testing.T) {
	for _, resource := range []string{"namespace", "worker-secret", "token-secret"} {
		t.Run(resource, func(t *testing.T) {
			ctx := context.Background()
			client, clusterID, _ := karpenterBootstrapTestClient(t)
			namespace := &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: karpenterBootstrapNamespace, Labels: karpenterBootstrapLabels(clusterID)}}
			if resource == "namespace" {
				namespace.Labels = nil
			}
			require.NoError(t, client.Create(ctx, namespace))
			if resource != "namespace" {
				key := types.NamespacedName{Namespace: karpenterBootstrapNamespace, Name: karpenterBootstrapSecretName}
				if resource == "token-secret" {
					key = karpenterBootstrapTokenKey(clusterID)
				}
				require.NoError(t, client.Create(ctx, &corev1.Secret{ObjectMeta: metav1.ObjectMeta{
					Name: key.Name, Namespace: key.Namespace, Labels: karpenterBootstrapLabels(uuid.NewString()),
				}}))
			}
			require.Error(t, ensureKarpenterBootstrap(ctx, client, clusterID))
			secrets := &corev1.SecretList{}
			require.NoError(t, client.List(ctx, secrets, ctrlclient.MatchingLabels(karpenterBootstrapLabels(clusterID))))
			require.Empty(t, secrets.Items, "a foreign collision must not allocate or claim bootstrap credentials")
		})
	}
}

func TestKarpenterBootstrapCleanupRevokesOnlyOwnedCredentials(t *testing.T) {
	ctx := context.Background()
	client, clusterID, _ := karpenterBootstrapTestClient(t)
	require.NoError(t, ensureKarpenterBootstrap(ctx, client, clusterID))
	unrelated := &corev1.Secret{ObjectMeta: metav1.ObjectMeta{Name: "unrelated", Namespace: karpenterBootstrapNamespace}}
	require.NoError(t, client.Create(ctx, unrelated))
	require.NoError(t, deleteKarpenterBootstrap(ctx, client, clusterID))
	require.NoError(t, deleteKarpenterBootstrap(ctx, client, clusterID), "cleanup must be idempotent")
	for _, key := range []types.NamespacedName{karpenterBootstrapTokenKey(clusterID), {Namespace: karpenterBootstrapNamespace, Name: karpenterBootstrapSecretName}} {
		require.True(t, apierrors.IsNotFound(client.Get(ctx, key, &corev1.Secret{})), "owned credential must be absent")
	}
	require.NoError(t, client.Get(ctx, ctrlclient.ObjectKeyFromObject(unrelated), &corev1.Secret{}))
	require.NoError(t, client.Get(ctx, types.NamespacedName{Name: karpenterBootstrapNamespace}, &corev1.Namespace{}), "installer owns namespace deletion")
}

func TestKarpenterBootstrapCleanupRejectsForeignBeforeRevocation(t *testing.T) {
	for _, resource := range []string{"namespace", "worker-secret", "token-secret"} {
		t.Run(resource, func(t *testing.T) {
			ctx := context.Background()
			client, clusterID, _ := karpenterBootstrapTestClient(t)
			require.NoError(t, ensureKarpenterBootstrap(ctx, client, clusterID))
			var object ctrlclient.Object
			switch resource {
			case "namespace":
				object = &corev1.Namespace{}
				require.NoError(t, client.Get(ctx, types.NamespacedName{Name: karpenterBootstrapNamespace}, object))
			case "worker-secret":
				object = karpenterWorkerBootstrapTestSecret(t, client)
			default:
				object = &corev1.Secret{}
				require.NoError(t, client.Get(ctx, karpenterBootstrapTokenKey(clusterID), object))
			}
			object.SetLabels(karpenterBootstrapLabels(uuid.NewString()))
			require.NoError(t, client.Update(ctx, object))
			require.Error(t, deleteKarpenterBootstrap(ctx, client, clusterID))
			require.NoError(t, client.Get(ctx, karpenterBootstrapTokenKey(clusterID), &corev1.Secret{}), "foreign collision must not partially revoke credentials")
			karpenterWorkerBootstrapTestSecret(t, client)
		})
	}
}

func TestKarpenterBootstrapRequiresPublicCADiscoveryBeforeWriting(t *testing.T) {
	ctx := context.Background()
	client, clusterID, _ := karpenterBootstrapTestClient(t)
	info := &corev1.ConfigMap{}
	require.NoError(t, client.Get(ctx, types.NamespacedName{Namespace: metav1.NamespacePublic, Name: "cluster-info"}, info))
	info.Data["kubeconfig"] = ""
	require.NoError(t, client.Update(ctx, info))
	require.Error(t, ensureKarpenterBootstrap(ctx, client, clusterID))
	secrets := &corev1.SecretList{}
	require.NoError(t, client.List(ctx, secrets))
	require.Empty(t, secrets.Items)
	require.True(t, apierrors.IsNotFound(client.Get(ctx, types.NamespacedName{Name: karpenterBootstrapNamespace}, &corev1.Namespace{})))
}

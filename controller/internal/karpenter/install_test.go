// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package karpenter

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"testing"

	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	rbacv1 "k8s.io/api/rbac/v1"
	extensionsv1 "k8s.io/apiextensions-apiserver/pkg/apis/apiextensions/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
)

func testOptions() Options {
	var crds strings.Builder
	for _, resource := range []struct{ group, version, kind, plural string }{{karpenterGroup, "v1", kindNodePool, "nodepools"}, {karpenterGroup, "v1", kindNodeClaim, "nodeclaims"}, {providerGroup, "v1alpha1", kindNICoNodeClass, "niconodeclasses"}} {
		fmt.Fprintf(&crds, "---\napiVersion: apiextensions.k8s.io/v1\nkind: CustomResourceDefinition\nmetadata:\n  name: %s.%s\nspec:\n  group: %s\n  scope: Cluster\n  names: {kind: %s, plural: %s}\n  versions: [{name: %s, served: true, storage: true}]\n", resource.plural, resource.group, resource.group, resource.kind, resource.plural, resource.version)
	}
	return Options{ClusterID: "11111111-1111-4111-8111-111111111111", NICoToken: "example-token", Bundle: map[string]string{
		"crds.yaml": crds.String(),
		"controller.yaml": `apiVersion: apps/v1
kind: Deployment
metadata: {name: karpenter, namespace: karpenter}
spec:
  replicas: 1
  selector: {matchLabels: {app: karpenter}}
  template:
    metadata: {labels: {app: karpenter}}
    spec:
      containers:
        - name: controller
          image: registry.example/karpenter-provider-nico:v0.1.0
          env: [{name: CLUSTER_NAME, value: wrong}]
`,
		"defaults.yaml": `apiVersion: karpenter.nico.nvidia.com/v1alpha1
kind: NICoNodeClass
metadata: {name: default}
spec: {siteID: example-site, bootstrapSecretRef: {name: worker-bootstrap, namespace: karpenter}}
---
apiVersion: karpenter.sh/v1
kind: NodePool
metadata: {name: default}
spec:
  template:
    spec:
      nodeClassRef: {group: karpenter.nico.nvidia.com, kind: NICoNodeClass, name: default}
  limits: {cpu: "8"}
`,
	}}
}

func testClient(t *testing.T, opts Options, established bool) client.Client {
	t.Helper()
	scheme := runtime.NewScheme()
	for _, add := range []func(*runtime.Scheme) error{corev1.AddToScheme, appsv1.AddToScheme, rbacv1.AddToScheme, extensionsv1.AddToScheme} {
		if err := add(scheme); err != nil {
			t.Fatal(err)
		}
	}
	for _, gvk := range []schema.GroupVersionKind{{Group: karpenterGroup, Version: "v1", Kind: kindNodePool}, {Group: karpenterGroup, Version: "v1", Kind: kindNodeClaim}, {Group: karpenterGroup, Version: "v1", Kind: "NodeOverlay"}, {Group: providerGroup, Version: "v1alpha1", Kind: kindNICoNodeClass}} {
		scheme.AddKnownTypeWithName(gvk, &unstructured.Unstructured{})
		scheme.AddKnownTypeWithName(gvk.GroupVersion().WithKind(gvk.Kind+"List"), &unstructured.UnstructuredList{})
	}
	b, err := parseBundle(opts.Bundle)
	if err != nil {
		t.Fatal(err)
	}
	objects := make([]client.Object, 0, 1+len(b.crds)+len(b.controller))
	objects = append(objects, &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: Namespace, Labels: map[string]string{OwnershipLabel: opts.ClusterID}}})
	for _, crd := range b.crds {
		label(crd, opts.ClusterID)
		if established {
			_ = unstructured.SetNestedSlice(crd.Object, []any{map[string]any{"type": "Established", "status": "True"}}, "status", "conditions")
		}
		objects = append(objects, crd)
	}
	for _, deployment := range b.controller {
		label(deployment, opts.ClusterID)
		_ = unstructured.SetNestedField(deployment.Object, int64(1), "status", "availableReplicas")
		objects = append(objects, deployment)
	}
	return fake.NewClientBuilder().WithScheme(scheme).WithObjects(objects...).Build()
}

func TestInstallPreservesEditedDefaultsAndPinsControllerPlacement(t *testing.T) {
	opts := testOptions()
	c := testClient(t, opts, true)
	ctx := context.Background()
	if err := Install(ctx, c, opts); !errors.Is(err, ErrPending) {
		t.Fatalf("expected default readiness wait, got %v", err)
	}
	pool := &unstructured.Unstructured{}
	pool.SetAPIVersion("karpenter.sh/v1")
	pool.SetKind(kindNodePool)
	if err := c.Get(ctx, client.ObjectKey{Name: "default"}, pool); err != nil {
		t.Fatal(err)
	}
	_ = unstructured.SetNestedField(pool.Object, "32", fieldSpec, "limits", "cpu")
	if err := c.Update(ctx, pool); err != nil {
		t.Fatal(err)
	}
	setDefaultsReady(t, c, opts)
	if err := Install(ctx, c, opts); err != nil {
		t.Fatal(err)
	}
	if err := c.Get(ctx, client.ObjectKey{Name: "default"}, pool); err != nil {
		t.Fatal(err)
	}
	if cpu, _, _ := unstructured.NestedString(pool.Object, fieldSpec, "limits", "cpu"); cpu != "32" {
		t.Fatalf("overwrote user's pool edit: %s", cpu)
	}
	deployment := &appsv1.Deployment{}
	if err := c.Get(ctx, client.ObjectKey{Namespace: Namespace, Name: "karpenter"}, deployment); err != nil {
		t.Fatal(err)
	}
	if _, ok := deployment.Spec.Template.Spec.NodeSelector[controlPlaneLabel]; !ok {
		t.Fatal("controller can be stranded at zero workers")
	}
	if len(deployment.Spec.Template.Spec.Tolerations) != 1 {
		t.Fatal("control-plane taint is not tolerated")
	}
	env := deployment.Spec.Template.Spec.Containers[0].Env
	if len(env) != 2 || env[0].Name != "CLUSTER_NAME" || env[0].Value != opts.ClusterID || env[1].Name != "NICO_TOKEN" || env[1].ValueFrom == nil || env[1].ValueFrom.SecretKeyRef == nil || env[1].ValueFrom.SecretKeyRef.Name != "nico-credentials" {
		t.Fatalf("wrong ownership environment: %+v", env)
	}
}

func setDefaultsReady(t *testing.T, c client.Client, opts Options) {
	t.Helper()
	b, err := parseBundle(opts.Bundle)
	if err != nil {
		t.Fatal(err)
	}
	for _, obj := range b.defaults {
		if err := c.Get(context.Background(), client.ObjectKeyFromObject(obj), obj); err != nil {
			t.Fatal(err)
		}
		if err := unstructured.SetNestedSlice(obj.Object, []any{map[string]any{"type": conditionReady, "status": string(metav1.ConditionTrue), fieldObservedGeneration: obj.GetGeneration()}}, "status", "conditions"); err != nil {
			t.Fatal(err)
		}
		if err := c.Update(context.Background(), obj); err != nil {
			t.Fatal(err)
		}
	}
}

func TestInstallWaitsForDefaultReadiness(t *testing.T) {
	for _, kind := range []string{kindNICoNodeClass, kindNodePool} {
		t.Run(kind, func(t *testing.T) {
			for _, tc := range []struct {
				name   string
				status map[string]any
			}{
				{name: "missing"},
				{name: "false", status: map[string]any{"conditions": []any{map[string]any{"type": conditionReady, "status": "False"}}}},
				{name: "unknown", status: map[string]any{"conditions": []any{map[string]any{"type": conditionReady, "status": "Unknown"}}}},
				{name: "stale-condition", status: map[string]any{"conditions": []any{map[string]any{"type": conditionReady, "status": string(metav1.ConditionTrue), fieldObservedGeneration: int64(1)}}}},
				{name: "stale-status", status: map[string]any{fieldObservedGeneration: int64(1), "conditions": []any{map[string]any{"type": conditionReady, "status": string(metav1.ConditionTrue)}}}},
			} {
				t.Run(tc.name, func(t *testing.T) {
					opts := testOptions()
					c := testClient(t, opts, true)
					ctx := context.Background()
					if err := Install(ctx, c, opts); !errors.Is(err, ErrPending) {
						t.Fatalf("expected new defaults to wait, got %v", err)
					}
					setDefaultsReady(t, c, opts)
					obj := &unstructured.Unstructured{}
					group, version := karpenterGroup, "v1"
					if kind == kindNICoNodeClass {
						group, version = providerGroup, "v1alpha1"
					}
					obj.SetGroupVersionKind(schema.GroupVersionKind{Group: group, Version: version, Kind: kind})
					if err := c.Get(ctx, client.ObjectKey{Name: "default"}, obj); err != nil {
						t.Fatal(err)
					}
					obj.SetGeneration(2)
					if tc.status == nil {
						unstructured.RemoveNestedField(obj.Object, "status")
					} else if err := unstructured.SetNestedMap(obj.Object, tc.status, "status"); err != nil {
						t.Fatal(err)
					}
					if err := c.Update(ctx, obj); err != nil {
						t.Fatal(err)
					}
					if err := Install(ctx, c, opts); !errors.Is(err, ErrPending) {
						t.Fatalf("expected %s readiness wait, got %v", kind, err)
					}
				})
			}
		})
	}
}

func TestInstallWaitsForCRDsAndRefusesForeignDefault(t *testing.T) {
	opts := testOptions()
	ctx := context.Background()
	c := testClient(t, opts, false)
	if err := Install(ctx, c, opts); !errors.Is(err, ErrPending) {
		t.Fatalf("expected CRD wait, got %v", err)
	}
	if err := c.Get(ctx, client.ObjectKey{Namespace: Namespace, Name: "nico-credentials"}, &corev1.Secret{}); !apierrors.IsNotFound(err) {
		t.Fatalf("wrote credentials before CRDs established: %v", err)
	}
	c = testClient(t, opts, true)
	b, err := parseBundle(opts.Bundle)
	if err != nil {
		t.Fatal(err)
	}
	if err := c.Create(ctx, b.defaults[0]); err != nil {
		t.Fatal(err)
	}
	if err := Install(ctx, c, opts); err == nil || !strings.Contains(err.Error(), "not owned") {
		t.Fatalf("adopted foreign default: %v", err)
	}
}

func TestBundleRejectsSecretsNodesAndArbitraryDefaults(t *testing.T) {
	for _, tc := range []struct{ name, key, manifest string }{
		{"secret", "controller.yaml", "apiVersion: v1\nkind: Secret\nmetadata: {name: accidental-secret}"},
		{"node", "controller.yaml", "apiVersion: v1\nkind: Node\nmetadata: {name: fake-node}"},
		{"default-configmap", "defaults.yaml", "apiVersion: v1\nkind: ConfigMap\nmetadata: {name: wrong}"},
		{"unpinned-image", "controller.yaml", strings.ReplaceAll(testOptions().Bundle["controller.yaml"], ":v0.1.0", ":latest")},
	} {
		t.Run(tc.name, func(t *testing.T) {
			opts := testOptions()
			opts.Bundle[tc.key] = tc.manifest
			if _, err := parseBundle(opts.Bundle); err == nil {
				t.Fatal("accepted unsupported bundle")
			}
		})
	}
}

func TestDeleteWorkersIncludesUserPoolsAndLeavesOtherProviders(t *testing.T) {
	opts := testOptions()
	c := testClient(t, opts, true)
	ctx := context.Background()
	for _, tc := range []struct{ kind, name, group string }{{kindNodePool, "user-pool", providerGroup}, {kindNodeClaim, "user-claim", providerGroup}, {kindNodePool, "other-pool", "karpenter.k8s.aws"}, {kindNodeClaim, "other-claim", "karpenter.k8s.aws"}} {
		obj := &unstructured.Unstructured{Object: map[string]any{"apiVersion": "karpenter.sh/v1", "kind": tc.kind, "metadata": map[string]any{fieldName: tc.name}}}
		path := []string{fieldSpec, "nodeClassRef", "group"}
		if tc.kind == kindNodePool {
			path = []string{fieldSpec, "template", fieldSpec, "nodeClassRef", "group"}
		}
		_ = unstructured.SetNestedField(obj.Object, tc.group, path...)
		if tc.kind == kindNodeClaim && tc.group == providerGroup {
			obj.SetFinalizers([]string{"karpenter.sh/termination"})
		}
		if err := c.Create(ctx, obj); err != nil {
			t.Fatal(err)
		}
	}
	if err := DeleteWorkers(ctx, c); !errors.Is(err, ErrPending) {
		t.Fatalf("expected finalizer wait, got %v", err)
	}
	if err := Uninstall(ctx, c, Options{ClusterID: opts.ClusterID}); !errors.Is(err, ErrPending) {
		t.Fatalf("uninstalled while worker exists: %v", err)
	}
	if err := c.Get(ctx, client.ObjectKey{Namespace: Namespace, Name: "karpenter"}, &appsv1.Deployment{}); err != nil {
		t.Fatalf("removed provider before worker termination: %v", err)
	}
	for _, kind := range []string{kindNodePool, kindNodeClaim} {
		obj := &unstructured.Unstructured{}
		obj.SetGroupVersionKind(schema.GroupVersionKind{Group: karpenterGroup, Version: "v1", Kind: kind})
		name := "other-pool"
		if kind == kindNodeClaim {
			name = "other-claim"
		}
		if err := c.Get(ctx, client.ObjectKey{Name: name}, obj); err != nil {
			t.Fatalf("deleted unrelated %s: %v", kind, err)
		}
	}
}

func TestUninstallWithoutBundlePreservesSharedCRDs(t *testing.T) {
	opts := testOptions()
	c := testClient(t, opts, true)
	ctx := context.Background()
	foreignClass := &unstructured.Unstructured{Object: map[string]any{"apiVersion": providerGroup + "/v1alpha1", "kind": kindNICoNodeClass, "metadata": map[string]any{fieldName: "user-class"}}}
	if err := c.Create(ctx, foreignClass); err != nil {
		t.Fatal(err)
	}
	if err := Uninstall(ctx, c, Options{ClusterID: opts.ClusterID}); !errors.Is(err, ErrPending) {
		t.Fatalf("expected namespace deletion wait, got %v", err)
	}
	// The fake API has no namespace controller. Finish its finalizer to emulate deletion.
	ns := &corev1.Namespace{}
	if err := c.Get(ctx, client.ObjectKey{Name: Namespace}, ns); err == nil {
		ns.Spec.Finalizers = nil
		ns.Finalizers = nil
		if err := c.Update(ctx, ns); err != nil {
			t.Fatal(err)
		}
		_ = c.Delete(ctx, ns)
	}
	for range 3 {
		err := Uninstall(ctx, c, Options{ClusterID: opts.ClusterID})
		if err == nil {
			break
		}
		if !errors.Is(err, ErrPending) {
			t.Fatal(err)
		}
	}
	crd := &extensionsv1.CustomResourceDefinition{}
	if err := c.Get(ctx, client.ObjectKey{Name: "niconodeclasses." + providerGroup}, crd); err != nil {
		t.Fatalf("removed a CRD with an unrelated class: %v", err)
	}
	if err := c.Get(ctx, client.ObjectKey{Name: "user-class"}, foreignClass); err != nil {
		t.Fatalf("removed unrelated class: %v", err)
	}
}

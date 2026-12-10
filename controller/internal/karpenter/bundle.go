// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

// Package karpenter installs the operator-selected NICo worker provider in a tenant cluster.
package karpenter

import (
	"errors"
	"fmt"
	"io"
	"strings"

	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime/schema"
	utilyaml "k8s.io/apimachinery/pkg/util/yaml"
)

const (
	// Namespace is reserved for the tenant's worker provisioning controller.
	Namespace = "karpenter"
	// OwnershipLabel pins installation ownership to the NVKE cluster's immutable identity.
	OwnershipLabel          = "nvke.nvidia.com/karpenter-cluster"
	providerGroup           = "karpenter.nico.nvidia.com"
	fieldManager            = "nvke-karpenter"
	kindDeployment          = "Deployment"
	rbacGroup               = "rbac.authorization.k8s.io"
	kindClusterRole         = "ClusterRole"
	kindClusterRoleBinding  = "ClusterRoleBinding"
	kindNICoNodeClass       = "NICoNodeClass"
	kindNodePool            = "NodePool"
	kindNodeClaim           = "NodeClaim"
	karpenterGroup          = "karpenter.sh"
	fieldSpec               = "spec"
	fieldName               = "name"
	fieldObservedGeneration = "observedGeneration"
	controlPlaneLabel       = "node-role.kubernetes.io/control-plane"
	conditionReady          = "Ready"
)

// Options holds an operator-selected manifest bundle and runtime credentials.
type Options struct {
	ClusterID string
	Bundle    map[string]string
	NICoToken string
}

type bundle struct {
	crds       []*unstructured.Unstructured
	controller []*unstructured.Unstructured
	defaults   []*unstructured.Unstructured
}

func installKinds() []schema.GroupVersionKind {
	return []schema.GroupVersionKind{
		{Version: "v1", Kind: "ServiceAccount"},
		{Version: "v1", Kind: "ConfigMap"},
		{Version: "v1", Kind: "Service"},
		{Group: "apps", Version: "v1", Kind: kindDeployment},
		{Group: rbacGroup, Version: "v1", Kind: "Role"},
		{Group: rbacGroup, Version: "v1", Kind: "RoleBinding"},
		{Group: rbacGroup, Version: "v1", Kind: kindClusterRole},
		{Group: rbacGroup, Version: "v1", Kind: kindClusterRoleBinding},
	}
}

func parseBundle(data map[string]string) (bundle, error) {
	var result bundle
	for _, entry := range []struct {
		key    string
		target *[]*unstructured.Unstructured
	}{{"crds.yaml", &result.crds}, {"controller.yaml", &result.controller}, {"defaults.yaml", &result.defaults}} {
		decoder := utilyaml.NewYAMLOrJSONDecoder(strings.NewReader(data[entry.key]), 4096)
		for {
			obj := &unstructured.Unstructured{}
			if err := decoder.Decode(obj); errors.Is(err, io.EOF) {
				break
			} else if err != nil {
				return result, fmt.Errorf("decode %s: %w", entry.key, err)
			}
			if len(obj.Object) == 0 {
				continue
			}
			if obj.GetName() == "" || obj.GetGenerateName() != "" {
				return result, fmt.Errorf("%s requires explicit object names", entry.key)
			}
			*entry.target = append(*entry.target, obj)
		}
		if len(*entry.target) == 0 {
			return result, fmt.Errorf("%s is required and must contain objects", entry.key)
		}
	}
	crdKinds := map[string]bool{}
	for _, obj := range result.crds {
		if obj.GetAPIVersion() != "apiextensions.k8s.io/v1" || obj.GetKind() != "CustomResourceDefinition" {
			return result, fmt.Errorf("crds.yaml may contain only provider CRDs")
		}
		group, _, _ := unstructured.NestedString(obj.Object, fieldSpec, "group")
		kind, _, _ := unstructured.NestedString(obj.Object, fieldSpec, "names", "kind")
		if (group != karpenterGroup || (kind != kindNodePool && kind != kindNodeClaim && kind != "NodeOverlay")) && (group != providerGroup || kind != kindNICoNodeClass) {
			return result, fmt.Errorf("unsupported CRD %s", obj.GetName())
		}
		if crdKinds[kind] {
			return result, fmt.Errorf("duplicate CRD kind %s", kind)
		}
		crdKinds[kind] = true
	}
	if !crdKinds[kindNodePool] || !crdKinds[kindNodeClaim] || !crdKinds[kindNICoNodeClass] {
		return result, fmt.Errorf("bundle requires NodePool, NodeClaim and NICoNodeClass CRDs")
	}
	deployments := 0
	for _, obj := range result.controller {
		if obj.GetKind() == "Namespace" && obj.GetAPIVersion() == "v1" && obj.GetName() == Namespace {
			continue
		}
		allowed := false
		for _, gvk := range installKinds() {
			if obj.GroupVersionKind() == gvk {
				allowed = true
				break
			}
		}
		if !allowed {
			return result, fmt.Errorf("controller.yaml does not permit %s", obj.GetKind())
		}
		if err := setNamespace(obj); err != nil {
			return result, err
		}
		if obj.GetKind() == kindDeployment {
			deployments++
			if obj.GetName() != "karpenter" {
				return result, fmt.Errorf("provider Deployment must be named karpenter")
			}
			containers, _, _ := unstructured.NestedSlice(obj.Object, fieldSpec, "template", fieldSpec, "containers")
			provider := false
			for _, raw := range containers {
				container, ok := raw.(map[string]any)
				if !ok {
					return result, fmt.Errorf("invalid provider container")
				}
				image, _ := container["image"].(string)
				last := image[strings.LastIndex(image, "/")+1:]
				if image == "" || (!strings.Contains(last, ":") && !strings.Contains(image, "@sha256:")) || strings.HasSuffix(image, ":latest") {
					return result, fmt.Errorf("provider images require an explicit version or digest")
				}
				if container[fieldName] == "controller" {
					provider = true
				}
			}
			if !provider {
				return result, fmt.Errorf("provider Deployment requires a controller container")
			}
		}
	}
	if deployments != 1 {
		return result, fmt.Errorf("controller.yaml requires exactly one provider Deployment")
	}
	var class, pool *unstructured.Unstructured
	for _, obj := range result.defaults {
		switch {
		case obj.GroupVersionKind() == (schema.GroupVersionKind{Group: providerGroup, Version: "v1alpha1", Kind: kindNICoNodeClass}) && class == nil:
			class = obj
		case obj.GroupVersionKind() == (schema.GroupVersionKind{Group: karpenterGroup, Version: "v1", Kind: kindNodePool}) && pool == nil:
			pool = obj
		default:
			return result, fmt.Errorf("defaults.yaml requires exactly one NICoNodeClass and one NodePool")
		}
		if obj.GetNamespace() != "" {
			return result, fmt.Errorf("default resources must be cluster scoped")
		}
	}
	if class == nil || pool == nil {
		return result, fmt.Errorf("defaults.yaml requires a NICoNodeClass and NodePool")
	}
	bootstrap, _, _ := unstructured.NestedStringMap(class.Object, fieldSpec, "bootstrapSecretRef")
	if bootstrap[fieldName] != "worker-bootstrap" || bootstrap["namespace"] != Namespace {
		return result, fmt.Errorf("default NICoNodeClass must reference karpenter/worker-bootstrap")
	}
	ref, _, _ := unstructured.NestedStringMap(pool.Object, fieldSpec, "template", fieldSpec, "nodeClassRef")
	if ref["group"] != providerGroup || ref["kind"] != kindNICoNodeClass || ref[fieldName] != class.GetName() {
		return result, fmt.Errorf("default NodePool must reference the bundled NICoNodeClass")
	}
	result.defaults = []*unstructured.Unstructured{class, pool}
	return result, nil
}

func setNamespace(obj *unstructured.Unstructured) error {
	if obj.GetKind() == kindClusterRole || obj.GetKind() == kindClusterRoleBinding {
		if obj.GetNamespace() != "" {
			return fmt.Errorf("%s must be cluster scoped", obj.GetKind())
		}
		return nil
	}
	if obj.GetNamespace() != "" && obj.GetNamespace() != Namespace {
		return fmt.Errorf("%s must be in namespace %s", obj.GetName(), Namespace)
	}
	obj.SetNamespace(Namespace)
	return nil
}

// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package karpenter

import (
	"context"
	"fmt"

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"sigs.k8s.io/controller-runtime/pkg/client"
)

// DeleteWorkers drains every NICo Karpenter pool and claim, including user-created pools.
// The provider and its credentials must remain available until this returns nil.
func DeleteWorkers(ctx context.Context, c client.Client) error {
	pending := false
	for _, kind := range []string{kindNodePool, kindNodeClaim} {
		items := objectList(schema.GroupVersionKind{Group: karpenterGroup, Version: "v1", Kind: kind})
		if err := c.List(ctx, items); missingAPI(err) {
			continue
		} else if err != nil {
			return err
		}
		for i := range items.Items {
			obj := &items.Items[i]
			path := []string{fieldSpec, "nodeClassRef", "group"}
			if kind == kindNodePool {
				path = []string{fieldSpec, "template", fieldSpec, "nodeClassRef", "group"}
			}
			group, _, _ := unstructured.NestedString(obj.Object, path...)
			if group != providerGroup {
				continue
			}
			pending = true
			if obj.GetDeletionTimestamp() != nil {
				continue
			}
			if err := c.Delete(ctx, obj); err != nil && !apierrors.IsNotFound(err) {
				return fmt.Errorf("delete NICo %s %s: %w", kind, obj.GetName(), err)
			}
		}
	}
	if pending {
		return fmt.Errorf("%w: waiting for NICo NodePools and NodeClaims to terminate", ErrPending)
	}
	return nil
}

// Uninstall removes only labeled installation resources, without requiring the original bundle.
// Shared CRDs are retained when any custom resources still use them.
func Uninstall(ctx context.Context, c client.Client, opts Options) error {
	if opts.ClusterID == "" {
		return fmt.Errorf("cluster ownership ID is required")
	}
	if err := DeleteWorkers(ctx, c); err != nil {
		return err
	}
	kinds := installKinds()
	kinds = append(kinds, schema.GroupVersionKind{Version: "v1", Kind: "Secret"}, schema.GroupVersionKind{Group: providerGroup, Version: "v1alpha1", Kind: kindNICoNodeClass})
	for _, gvk := range kinds {
		items := objectList(gvk)
		options := []client.ListOption{client.MatchingLabels{OwnershipLabel: opts.ClusterID}}
		if namespaced(gvk.Kind) {
			options = append(options, client.InNamespace(Namespace))
		}
		if err := c.List(ctx, items, options...); missingAPI(err) {
			continue
		} else if err != nil {
			return err
		}
		for i := range items.Items {
			if err := c.Delete(ctx, &items.Items[i]); err != nil && !apierrors.IsNotFound(err) {
				return err
			}
		}
	}
	ns := &corev1.Namespace{}
	if err := c.Get(ctx, client.ObjectKey{Name: Namespace}, ns); err == nil {
		if ns.Labels[OwnershipLabel] != opts.ClusterID {
			return fmt.Errorf("refusing to delete unowned provider namespace")
		}
		if ns.DeletionTimestamp == nil {
			if err := c.Delete(ctx, ns); err != nil && !apierrors.IsNotFound(err) {
				return err
			}
		}
		return fmt.Errorf("%w: waiting for provider namespace deletion", ErrPending)
	} else if !apierrors.IsNotFound(err) {
		return err
	}
	crds := objectList(schema.GroupVersionKind{Group: "apiextensions.k8s.io", Version: "v1", Kind: "CustomResourceDefinition"})
	if err := c.List(ctx, crds, client.MatchingLabels{OwnershipLabel: opts.ClusterID}); err != nil {
		return err
	}
	pending := false
	for i := range crds.Items {
		crd := &crds.Items[i]
		group, _, _ := unstructured.NestedString(crd.Object, fieldSpec, "group")
		if group != karpenterGroup && group != providerGroup {
			continue
		}
		kind, _, _ := unstructured.NestedString(crd.Object, fieldSpec, "names", "kind")
		versions, _, _ := unstructured.NestedSlice(crd.Object, fieldSpec, "versions")
		version := ""
		for _, raw := range versions {
			entry, ok := raw.(map[string]any)
			if ok && entry["served"] == true {
				version, _ = entry[fieldName].(string)
				break
			}
		}
		if kind == "" || version == "" {
			continue
		}
		resources := objectList(schema.GroupVersionKind{Group: group, Version: version, Kind: kind})
		if err := c.List(ctx, resources); err != nil && !missingAPI(err) {
			return err
		}
		if len(resources.Items) > 0 {
			continue
		}
		if err := c.Delete(ctx, crd); err != nil && !apierrors.IsNotFound(err) {
			return err
		}
		pending = true
	}
	if pending {
		return fmt.Errorf("%w: waiting for owned CRD deletion", ErrPending)
	}
	return nil
}

func namespaced(kind string) bool {
	return kind != kindClusterRole && kind != kindClusterRoleBinding && kind != kindNICoNodeClass
}

func missingAPI(err error) bool { return apierrors.IsNotFound(err) || meta.IsNoMatchError(err) }

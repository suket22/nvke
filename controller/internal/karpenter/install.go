// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package karpenter

import (
	"context"
	"encoding/base64"
	"errors"
	"fmt"

	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/util/validation"
	"sigs.k8s.io/controller-runtime/pkg/client"
)

// ErrPending requests a retry while Kubernetes completes an asynchronous operation.
var ErrPending = errors.New("karpenter installation is pending")

// Install applies the owned provider installation and seeds defaults without overwriting user edits.
func Install(ctx context.Context, c client.Client, opts Options) error {
	if opts.ClusterID == "" || len(validation.IsValidLabelValue(opts.ClusterID)) != 0 {
		return fmt.Errorf("a valid cluster ownership ID is required")
	}
	b, err := parseBundle(opts.Bundle)
	if err != nil {
		return err
	}
	if opts.NICoToken == "" {
		return fmt.Errorf("NICo credentials are required")
	}
	ns := &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: Namespace, Labels: map[string]string{OwnershipLabel: opts.ClusterID}}}
	currentNS := &corev1.Namespace{}
	if err := c.Get(ctx, client.ObjectKey{Name: Namespace}, currentNS); apierrors.IsNotFound(err) {
		if err := c.Create(ctx, ns); err != nil {
			return fmt.Errorf("create provider namespace: %w", err)
		}
	} else if err != nil {
		return err
	} else if currentNS.Labels[OwnershipLabel] != opts.ClusterID {
		return fmt.Errorf("namespace %s is not owned by cluster %s", Namespace, opts.ClusterID)
	}
	for _, obj := range b.crds {
		if err := applyOwned(ctx, c, obj, opts.ClusterID); err != nil {
			return err
		}
	}
	for _, obj := range b.crds {
		current := obj.DeepCopy()
		if err := c.Get(ctx, client.ObjectKeyFromObject(obj), current); err != nil {
			return err
		}
		conditions, _, _ := unstructured.NestedSlice(current.Object, "status", "conditions")
		established := false
		for _, raw := range conditions {
			condition, ok := raw.(map[string]any)
			if ok && condition["type"] == "Established" && condition["status"] == "True" {
				established = true
			}
		}
		if !established {
			return fmt.Errorf("%w: CRD %s is not established", ErrPending, obj.GetName())
		}
	}
	if mapper, ok := c.RESTMapper().(meta.ResettableRESTMapper); ok {
		mapper.Reset()
	}
	credentials := &unstructured.Unstructured{Object: map[string]any{"apiVersion": "v1", "kind": "Secret", "metadata": map[string]any{fieldName: "nico-credentials", "namespace": Namespace}, "type": "Opaque", "data": map[string]any{"token": base64.StdEncoding.EncodeToString([]byte(opts.NICoToken))}}}
	if err := applyOwned(ctx, c, credentials, opts.ClusterID); err != nil {
		return err
	}
	for _, obj := range b.controller {
		if obj.GetKind() == kindDeployment {
			if err := configureDeployment(obj, opts.ClusterID); err != nil {
				return err
			}
		}
		if err := applyOwned(ctx, c, obj, opts.ClusterID); err != nil {
			return err
		}
	}
	deployment := &appsv1.Deployment{}
	if err := c.Get(ctx, client.ObjectKey{Namespace: Namespace, Name: "karpenter"}, deployment); err != nil {
		return err
	}
	if deployment.Status.ObservedGeneration < deployment.Generation || deployment.Status.AvailableReplicas < 1 {
		return fmt.Errorf("%w: provider Deployment is not available", ErrPending)
	}
	for _, obj := range b.defaults {
		label(obj, opts.ClusterID)
		current := obj.DeepCopy()
		if err := c.Get(ctx, client.ObjectKeyFromObject(obj), current); err == nil {
			if current.GetLabels()[OwnershipLabel] != opts.ClusterID {
				return fmt.Errorf("default %s %s is not owned by this cluster", obj.GetKind(), obj.GetName())
			}
			continue
		} else if !apierrors.IsNotFound(err) {
			return err
		}
		if err := c.Create(ctx, obj); err != nil {
			return fmt.Errorf("create default %s %s: %w", obj.GetKind(), obj.GetName(), err)
		}
	}
	for _, obj := range b.defaults {
		current := obj.DeepCopy()
		if err := c.Get(ctx, client.ObjectKeyFromObject(obj), current); err != nil {
			return err
		}
		if !defaultReady(current) {
			return fmt.Errorf("%w: default %s %s is not ready", ErrPending, current.GetKind(), current.GetName())
		}
	}
	return nil
}

func defaultReady(obj *unstructured.Unstructured) bool {
	if observed, present, err := unstructured.NestedInt64(obj.Object, "status", fieldObservedGeneration); err != nil || (present && observed < obj.GetGeneration()) {
		return false
	}
	conditions, _, _ := unstructured.NestedSlice(obj.Object, "status", "conditions")
	for _, raw := range conditions {
		condition, ok := raw.(map[string]any)
		if !ok || condition["type"] != conditionReady || condition["status"] != string(metav1.ConditionTrue) {
			continue
		}
		observed, present, err := unstructured.NestedInt64(condition, fieldObservedGeneration)
		return err == nil && (!present || observed >= obj.GetGeneration())
	}
	return false
}

func label(obj *unstructured.Unstructured, id string) {
	labels := obj.GetLabels()
	if labels == nil {
		labels = map[string]string{}
	}
	labels[OwnershipLabel] = id
	obj.SetLabels(labels)
}

func applyOwned(ctx context.Context, c client.Client, obj *unstructured.Unstructured, id string) error {
	current := obj.DeepCopy()
	if err := c.Get(ctx, client.ObjectKeyFromObject(obj), current); err == nil {
		if current.GetLabels()[OwnershipLabel] != id {
			return fmt.Errorf("%s %s is not owned by this cluster", obj.GetKind(), obj.GetName())
		}
	} else if !apierrors.IsNotFound(err) {
		return err
	}
	label(obj, id)
	if err := c.Apply(ctx, client.ApplyConfigurationFromUnstructured(obj), client.FieldOwner(fieldManager), client.ForceOwnership); err != nil {
		return fmt.Errorf("apply %s %s: %w", obj.GetKind(), obj.GetName(), err)
	}
	return nil
}

func configureDeployment(obj *unstructured.Unstructured, id string) error {
	if err := unstructured.SetNestedStringMap(obj.Object, map[string]string{controlPlaneLabel: ""}, fieldSpec, "template", fieldSpec, "nodeSelector"); err != nil {
		return err
	}
	tolerations, _, _ := unstructured.NestedSlice(obj.Object, fieldSpec, "template", fieldSpec, "tolerations")
	hasToleration := false
	for _, raw := range tolerations {
		value, ok := raw.(map[string]any)
		if ok && value["key"] == controlPlaneLabel && value["operator"] == "Exists" && (value["effect"] == "NoSchedule" || value["effect"] == "") {
			hasToleration = true
		}
	}
	if !hasToleration {
		tolerations = append(tolerations, map[string]any{"key": controlPlaneLabel, "operator": "Exists", "effect": "NoSchedule"})
	}
	if err := unstructured.SetNestedSlice(obj.Object, tolerations, fieldSpec, "template", fieldSpec, "tolerations"); err != nil {
		return err
	}
	containers, _, _ := unstructured.NestedSlice(obj.Object, fieldSpec, "template", fieldSpec, "containers")
	for _, raw := range containers {
		container, ok := raw.(map[string]any)
		if !ok {
			return fmt.Errorf("invalid provider container")
		}
		if container[fieldName] != "controller" {
			continue
		}
		env, _, _ := unstructured.NestedSlice(container, "env")
		filtered := make([]any, 0, len(env)+1)
		for _, entry := range env {
			variable, ok := entry.(map[string]any)
			if ok && variable[fieldName] != "CLUSTER_NAME" && variable[fieldName] != "NICO_TOKEN" {
				filtered = append(filtered, entry)
			}
		}
		container["env"] = append(filtered, map[string]any{fieldName: "CLUSTER_NAME", "value": id}, map[string]any{fieldName: "NICO_TOKEN", "valueFrom": map[string]any{"secretKeyRef": map[string]any{fieldName: "nico-credentials", "key": "token"}}})
	}
	return unstructured.SetNestedSlice(obj.Object, containers, fieldSpec, "template", fieldSpec, "containers")
}

func objectList(gvk schema.GroupVersionKind) *unstructured.UnstructuredList {
	list := &unstructured.UnstructuredList{}
	list.SetGroupVersionKind(gvk.GroupVersion().WithKind(gvk.Kind + "List"))
	return list
}

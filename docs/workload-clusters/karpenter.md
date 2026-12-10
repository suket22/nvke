# Karpenter-managed NICo workers (proof of concept)

An opt-in NICo cluster can install the NICo Karpenter provider after NVKE has
initialized its control plane and networking. NVKE keeps control-plane ownership;
Karpenter provisions, drains and releases worker instances through NICo directly.
Additional worker pools are Kubernetes `NodePool` and `NICoNodeClass` objects in
the workload cluster.

This path is experimental. The installer is separate from worker image preparation.
It does not implement NVKE agent enrollment or OVN host preparation for Karpenter
workers, and does not establish physical hardware or GPU support.

## Prepare the installation bundle

Use the public [NICo provider](https://github.com/suket22/karpenter-provider-nico)
and its pinned upstream Karpenter CRDs. The current provider uses Karpenter
`v1.13.0`; keep the controller image and CRDs compatible. Publish a versioned or
digest-pinned provider image that the workload cluster can pull.

Prepare three files:

| File | Contents |
| --- | --- |
| `crds.yaml` | Karpenter NodePool/NodeClaim CRDs and the provider's NICoNodeClass CRD. The compatible NodeOverlay CRD may also be included. |
| `controller.yaml` | Provider ServiceAccount, RBAC and a Deployment named `karpenter` with a container named `controller`, in namespace `karpenter`. |
| `defaults.yaml` | Exactly one NICoNodeClass and one Karpenter NodePool referencing it. |

The provider repository's `config/controller.yaml`, `config/crds/` and
`config/demo/nodepool.yaml` are starting points. Before creating the bundle:

- Replace the local demo image and `imagePullPolicy: Never` with your published
  image and an appropriate pull policy.
- Set `NICO_ENDPOINT` to an endpoint reachable from the workload cluster and
  `NICO_ORG_ID` to the target organization.
- Configure the default NICoNodeClass's site, VPC, subnet, instance type, capacity,
  architecture and concrete boot settings for the target environment.
- Set its `bootstrapSecretRef` to `{name: worker-bootstrap, namespace: karpenter}`.
- Select a worker image with compatible Kubernetes packages and CNI prerequisites.
  VM workers require real cloud-init and guest networking; container-demo image
  settings are insufficient for that validation.

The installer supplies the NICo token through `nico-credentials`, sets
`CLUSTER_NAME` to the NVKE cluster UUID, and places the provider on control-plane
nodes. It rejects Secrets and Nodes in the bundle. Do not put credentials into
the ConfigMap.

Create the bundle in the NVKE controller's configured management namespace:

```sh
kubectl --kubeconfig <MANAGEMENT_KUBECONFIG> -n <MANAGEMENT_NAMESPACE> \
  create configmap vm-demo-karpenter \
  --from-file=crds.yaml --from-file=controller.yaml --from-file=defaults.yaml
```

Supply a dedicated, tenant-scoped NICo token from a file, and explicitly bind that
Secret to the intended cluster name:

```sh
kubectl --kubeconfig <MANAGEMENT_KUBECONFIG> -n <MANAGEMENT_NAMESPACE> \
  create secret generic vm-demo-nico --from-file=token=<TENANT_TOKEN_FILE>
kubectl --kubeconfig <MANAGEMENT_KUBECONFIG> -n <MANAGEMENT_NAMESPACE> \
  label secret vm-demo-nico nvke.nvidia.com/karpenter-cluster-name=vm-demo
```

## Opt in when creating the cluster

Add the following fields to an otherwise valid NICo cluster creation request:

```yaml
name: vm-demo
nico:
  orgID: <ORGANIZATION>
  siteID: <SITE_UUID>
  vpcID: <VPC_UUID>
  karpenter:
    manifestConfigMapName: vm-demo-karpenter
    credentialsSecretName: vm-demo-nico
nodePools: []
```

Include the normal control-plane configuration and release selection. This
snippet is not a complete cluster spec. Karpenter configuration is fixed at
creation, is not supported for cluster self-adoption, and cannot be combined
with NVKE-managed worker pools. Omit `nico.karpenter` for ordinary NVKE behavior.

Installation waits for CRD establishment and controller availability. Defaults
are created once: activity retries preserve user edits to their specifications.
Resources are labeled with the immutable NVKE cluster UUID, and an unrelated
installation with the same names is not adopted.

The installer creates a dedicated Kubernetes bootstrap token and the provider's
worker-bootstrap Secret. For this proof of concept the token has no expiration;
it is revoked during cluster teardown. No bootstrap RBAC or certificate approval
policy is broadened. The target cluster must already authorize the normal
kubeadm bootstrap group. Production credential rotation is future work.

## Verify and manage workers

Point `KUBECONFIG` at the workload cluster:

```sh
kubectl -n karpenter get deployment karpenter
kubectl get nodepools,niconodeclasses
kubectl get nodeclaims,nodes
```

Create a workload that selects the default pool's labels and requires worker
capacity. Require a Ready worker, Running workload, DNS and Service connectivity,
and working logs/exec. Restart Karpenter and verify it recovers the same NICo
instance. Remove the workload and check that its worker instance is released.

Create further capacity pools directly through the workload Kubernetes API:

```sh
kubectl apply -f additional-nico-nodeclass.yaml
kubectl apply -f additional-nodepool.yaml
```

NVKE's legacy worker inventory, worker upgrades and remediation do not manage
these workers. Karpenter and its configured image/NodeClass remain their owners.

## Delete the cluster

Use the normal NVKE cluster deletion operation. Before removing control-plane
nodes, the teardown workflow deletes all NICo-backed Karpenter NodePools and
NodeClaims, including user-created pools, and waits for their finalizers. It then
revokes bootstrap credentials and removes the provider installation. The provider
and NICo credentials remain available while workers are terminating.

If worker deletion is blocked, the control plane is retained for diagnosis. The
cleanup uses persisted cluster configuration and resource ownership labels; it
does not require the original installation ConfigMap to remain present. Other
providers' pools and shared CRDs that still contain resources are retained.
The management Cluster records when installation starts. If control-plane
creation fails before that point, deletion skips tenant-side cleanup rather
than waiting for an API server that never became available.

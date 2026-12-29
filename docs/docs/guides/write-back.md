---
title: Recording Values in Infrahub
sidebar_position: 5
---
import Admonition from '@theme/Admonition';

# Recording values of Kubernetes resources in Infrahub

A team that describes its infrastructure in Infrahub does not know some values until the resources exist. The identifier that a cloud provider gives to a VPC and the endpoint of a new database are two examples. With an `InfrahubWriteBack` resource, the team selects these values in its Kubernetes resources, and Vidra records them as attributes of Infrahub nodes. People and automation can then read them in Infrahub, with the other attributes of the same node.

Vidra works in passes, every 30 seconds by default. In each pass it:

1. reads the selected resources in the cluster where Vidra runs,
2. reads their nodes in Infrahub,
3. writes the attributes that are different.

When nothing changed, Vidra writes nothing.

## Prerequisites in Infrahub and Kubernetes

- **The nodes exist in Infrahub.** Vidra updates nodes and never creates one.
- **The kind of the nodes has a `human_friendly_id` in the Infrahub schema.** Vidra finds each node by its human friendly ID.
- **A Secret contains the Infrahub account.** It is the Secret that `InfrahubSync` uses. Its label `infrahub-api-url` has the host name of `infrahubAPIURL`, without `https://` and without the port. See [Creating an `infrahub-credentials` Secret](usage#creating-an-infrahub-credentials-secret).
- **The Infrahub account can view and update the nodes.** To write to the default branch, it also needs the global permission `edit_default_branch`.

## Creating an `InfrahubWriteBack` resource

In this example, the Infrahub schema has two kinds:

- `InfraCloudResource`, with `human_friendly_id: ["network__name__value", "name__value"]` and the attribute `identifier`
- `InfraDatabase`, with `human_friendly_id: ["name__value"]` and the attribute `endpoint`

```yaml
apiVersion: infrahub.operators.com/v1alpha1
kind: InfrahubWriteBack
metadata:
  name: infrahubwriteback-sample
spec:
  source:
    infrahubAPIURL: "https://infrahub-server.infrahub.orb.local"
    # The branch in Infrahub that receives the values. The default is main. (Optional)
    targetBranch: "main"
  rules:
    # Record the identifier that the cloud provider gives to each VPC and each subnet
    - resources:
        - apiVersion: ec2.aws.upbound.io/v1beta1
          kinds: [VPC, Subnet]
      # Without a label selector, the rule selects every resource of these kinds. (Optional)
      labelSelector:
        matchLabels:
          managed-by: vidra
      node:
        kind: InfraCloudResource
        # The elements have the order of human_friendly_id in the Infrahub schema
        humanFriendlyID:
          - annotation: example.com/network
          - annotation: example.com/resource
      attributes:
        identifier:
          field: status.atProvider.id
    # Record the endpoint of each database from its connection Secret
    - resources:
        - apiVersion: v1
          kinds: [Secret]
      # Without a namespace, the rule selects resources in every namespace. (Optional)
      namespace: databases
      labelSelector:
        matchLabels:
          example.com/record: "true"
      node:
        kind: InfraDatabase
        humanFriendlyID:
          - label: example.com/database
      attributes:
        endpoint:
          field: data.endpoint
```

The first rule reads this VPC, and records `vpc-0a1b2c3d` in the attribute `identifier` of the node `InfraCloudResource` with the human friendly ID `["backbone", "main-vpc"]`:

```yaml
apiVersion: ec2.aws.upbound.io/v1beta1
kind: VPC
metadata:
  name: backbone-main
  labels:
    managed-by: vidra
  annotations:
    example.com/network: backbone
    example.com/resource: main-vpc
status:
  atProvider:
    id: vpc-0a1b2c3d
```

The Infrahub Transformation that generates the manifest can set both annotations, because it reads the same nodes.

### Sources of a value

Each element of `humanFriendlyID` and each attribute has exactly one of these sources:

- `field`: the path of a field, with a dot between the names, for example `status.atProvider.id`. The path cannot go through a list, or through a name that contains a dot.
- `annotation`: the key of an annotation, for example `crossplane.io/external-name`.
- `label`: the key of a label.

The value is a text, a number or a boolean. Vidra decodes the values of a Secret under `data`.

### A value for a field that is missing

Some controllers remove a field when its value is zero, false or empty. For example, Crossplane counts the resources that use a `ProviderConfig` in the field `status.users`, and removes the field when no resource uses it. Without a `default`, the attribute in Infrahub then keeps the last count.

An attribute can have a `default` next to its source. Vidra records it while the resource exists and does not have the value:

```yaml
attributes:
  managed_resources:
    field: status.users
    default: "0"
```

Vidra records the default also before the controller sets the field for the first time. When the resource is deleted, Vidra records nothing, and the attribute keeps its last value.

<Admonition type="warning" title="Values of a Secret">
Everyone who can view the node in Infrahub can view a value that Vidra records from a Secret. Vidra does not write the values of Secrets in its own messages. When Infrahub refuses a value, its error text can contain that value, and Vidra copies the text to the status.
</Admonition>

## Checking what Vidra recorded

```sh
kubectl get infrahubwritebacks
```

```
NAME                       STATE     RECORDED   WAITING   FAILED   ERROR   AGE
infrahubwriteback-sample   Pending   4          1         0                5m
```

- `Succeeded`: every selected resource is recorded.
- `Pending`: at least one resource does not have all its values yet, and nothing failed.
- `Failed`: at least one resource or one rule failed. `ERROR` names the resources and the reasons.

The status has one entry for each rule and each resource that it selects:

```sh
kubectl get infrahubwriteback infrahubwriteback-sample -o yaml
```

```yaml
status:
  writeBackState: Pending
  recorded: 4
  waiting: 1
  failed: 0
  resources:
    - apiVersion: ec2.aws.upbound.io/v1beta1
      kind: VPC
      name: backbone-main
      node:
        kind: InfraCloudResource
        humanFriendlyID: ["backbone", "main-vpc"]
      state: Waiting
      message: waiting for identifier (field status.atProvider.id)
```

`state` is one of:

- `Recorded`: Infrahub contains every value of the resource. `lastWriteBackTime` is the last time that Vidra wrote one of them.
- `Waiting`: the resource does not have some of its values yet. `message` names their attributes. Vidra records the other values.
- `Failed`: `message` contains the reason, for example a node that does not exist or the error text of Infrahub.

When a rule selects no resource, `status.message` names the rule. The state can still be `Succeeded`, because the resources may not exist yet.

## Which values Vidra writes and which it keeps

- **Vidra replaces an edited value.** The Kubernetes resource is the source of the value. When a person edits a recorded attribute in Infrahub, Vidra writes the value of the resource again in the next pass.
- **Vidra never erases a value.** When a field is missing or empty and has no `default`, or when the resource is deleted, the attribute in Infrahub keeps its last value. The same applies when a rule or the `InfrahubWriteBack` resource is deleted.
- **Vidra does not choose between two values.** When two resources of one `InfrahubWriteBack` give different values for the same attribute of the same node, both fail and Vidra writes neither value. Vidra does not compare two `InfrahubWriteBack` resources: do not record the same attribute with both.
- **A failure does not stop the other resources.** Vidra records them, and tries the failed ones again in the next pass. When Infrahub does not answer or refuses the login, Vidra stops the pass and tries everything again in the next one.
- **Vidra writes attributes of the kind `HashedPassword` in each pass.** Infrahub returns only the hash, so the comparison always finds a difference.

## Giving the recorded identifiers of Crossplane resources back to Kubernetes

Crossplane finds the cloud resource of a managed resource with the annotation `crossplane.io/external-name`. A managed resource that is created again without this annotation can create a second cloud resource. A team prevents this when the manifest contains the recorded identifier:

1. A rule records the annotation `crossplane.io/external-name` in Infrahub.
2. The Infrahub Transformation writes the recorded value in the same annotation of the manifest. Infrahub must generate the artifact again after Vidra records a value.
3. When the Kubernetes resource is lost, Vidra creates it again from the artifact, and Crossplane finds the existing cloud resource.

**Vidra keeps the external name of an existing resource.** When the Kubernetes resource already has a value in `crossplane.io/external-name`, Vidra applies the manifest with that value, also when the manifest has another value or none. An artifact that Infrahub generated before the last change of the identifier therefore does not replace the current one. For the same reason, an artifact cannot change the external name of an existing resource. To change it, edit the annotation of the Kubernetes resource.

## Changing the interval

Set `requeueWriteBackAfter` in the [ConfigMap of Vidra](usage#configuring-vidra) and restart the operator. The default is 30 seconds. Unlike the other intervals, `0` does not disable the passes: Vidra uses the default.

<Admonition type="warning" title="Keep the other intervals in the ConfigMap">
The ConfigMap must also contain `requeueSyncAfter` and `requeueResourcesAfter`. Without them, the operator stops with an error when it starts.
</Admonition>

A changed Secret or a new resource does not start a pass. Vidra reads it in the next pass.

## Replacing a resource that uses `resourceSelector` and `mappings`

Earlier versions of `InfrahubWriteBack` have the fields `resourceSelector` and `mappings`. This version does not read them.

1. Apply the new CRD from `charts/vidra-operator/crds`. Helm does not update CRDs when it upgrades a chart.
2. Delete the existing `InfrahubWriteBack` resources, and create them again with `rules`.

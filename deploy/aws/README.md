# CheapTable on AWS (Valkvork)

A complete CheapTable cell in one AWS region, run by
[Valkvork](https://github.com/VALKV-LABS/valkvork). Terraform (or OpenTofu) builds the
machines; Valkvork manifests run the services. Design: [spec §14](../../docs/spec.md#14-deployment-on-aws-valkvork).

| | What | Where | Tool |
|---|---|---|---|
| **Infrastructure** | VPC over 3 AZs, nodes, NLB, IAM, S3 data bucket, ECR, Valkvork secrets in SSM | `*.tf` here | `make plan` / `make apply` |
| **Machines** | Stock Ubuntu 24.04; user data installs Docker and a pinned Valkvork release (checked against its `SHA256SUMS`) | [templates/](templates/) | cloud-init, then `cheaptable-valkvork-bootstrap` at every boot |
| **Images** | `cheaptable-node`, `cheaptable-control`, `cheaptable-compactor` from the workspace [Dockerfile](../../Dockerfile) | ECR | `make images` |
| **Deployment** | Which service runs on which node class, with which image and settings | [workloads/](workloads/) | `make deploy`: `valkvork apply`, one manifest at a time |

Terraform never starts a CheapTable service; a service is always a manifest.

## The cell

| Node class | Count | Default type | Runs |
|---|---|---|---|
| `controller` | 1 | `t4g.small` | Valkvork controller + agent, `cheaptable-control` |
| `etcd` | 3 (one per AZ) | `t4g.small` | `etcd` |
| `storage` | 3+ | `i4g.large` | `cheaptable-node`, WAL + cache on instance-store NVMe at `/nvme` |
| `edge` | 2+ | `t4g.small` | `valkv-apg` behind the NLB (once its etcd mode ships, M4) |

Nodes get public IPs for outbound traffic only (no NAT gateway, to keep a dev cell
cheap). The security groups admit nothing from the internet except 80/443 through the
NLB. Nodes reach each other freely within the cell, and reach S3 through a gateway
endpoint. Operators use **Session Manager**: the Valkvork admin API and UI listen on
the controller's localhost and are reached by a port forward.

### Single-node dev cell

Run a throwaway dev cell on one `controller-0` instance (`t4g.medium`, 1 AZ) alongside or instead of a full cell using the `*-single` Make targets (isolated in the `single-node` OpenTofu/Terraform workspace):

```bash
cd deploy/aws
make init
# optional overrides (coexists with terraform.tfvars):
# cp single-node.tfvars.example single-node.tfvars
make plan-single
make apply-single

TAG=dev-$(git rev-parse --short HEAD)
make images-single deploy-single IMAGE_TAG=$TAG
make status-single
make ui-single
make destroy-single
```

It runs Valkvork (controller + agent), 1 `etcd` member, `cheaptable-control`, `cheaptable-node`, and `valkv-apg` behind the NLB, and `make deploy-single` automatically loads smaller resource reservations from [workloads/single-node.env](workloads/single-node.env). Non-HA tables only, no per-service IAM isolation, and `etcd` / `cheaptable-node` share the single instance's root volume unless `controller.instance_type` has instance-store NVMe.

## Use

Needs: `tofu` ≥ 1.10 (or `TF=terraform`), the AWS CLI with the
[Session Manager plugin](https://docs.aws.amazon.com/systems-manager/latest/userguide/session-manager-working-with-install-plugin.html),
`jq`, `docker buildx`, and the `valkvork` CLI
(`cargo install --git https://github.com/VALKV-LABS/valkvork valkvork-cli`, or a sibling
checkout at `../valkvork`).

```bash
cd deploy/aws
cp terraform.tfvars.example terraform.tfvars      # region, sizes, access (or use make *-single for 1-node dev)
make init
make plan
make apply                                        # shows the plan, waits for "yes"

TAG=dev-$(git rev-parse --short HEAD)
make images IMAGE_TAG=$TAG                        # build for the cell's arch, push to ECR
make deploy-plan IMAGE_TAG=$TAG                   # what valkvork would change
make deploy IMAGE_TAG=$TAG                        # etcd, cheaptable-control, cheaptable-node, in order

make status                                       # services and nodes
make ui                                           # https://localhost:50052/ui
make vk ARGS='workloads --service cheaptable-node'
```

`make help` lists everything. Values that are not from Terraform (image tags, sizes,
the service order) are in [workloads/values.env](workloads/values.env); any of them
can be overridden for one run from the shell.

## Changes

| Change | How |
|---|---|
| A new CheapTable build | `make images deploy IMAGE_TAG=dev-<sha>`; tags are immutable, never `latest` |
| A CheapTable release | Copy `prabhjot1985/cheaptable-*:X.Y.Z` from Docker Hub into ECR as `vX.Y.Z` ([docs/aws-deployment.md](../../docs/aws-deployment.md#2-images)), then `make deploy IMAGE_TAG=vX.Y.Z` |
| More storage or edge nodes | `storage.count` / `edge.count` in `terraform.tfvars`, `make apply`, then `make deploy` (replicas follow the counts) |
| A new Valkvork release or Ubuntu image | `valkvork_version` / `ami_id`, `make apply` (existing nodes are untouched), then `make roll NODE=<name>` one node at a time: drain, replace, re-register |
| Tear down | `make deploy` nothing more, then `make destroy`. The data bucket and ECR survive unless `data_bucket_force_destroy` / `ecr_force_delete` |

## Limits of this tree

- **State holds secrets.** Valkvork's CA key and tokens are generated in Terraform and
  stored in its state. Use the S3 backend for any shared cell (`backend.tf.example`).
- **Controller database on the root volume.** If the controller instance is replaced,
  Valkvork's desired state is gone; `make deploy` restores it, since the manifests are
  the source of truth. Running workloads are never stopped by a controller outage.
- **etcd membership is static.** Members are named by private IP. A replaced etcd node
  needs `etcdctl member remove`/`member add` before `make deploy SVC=etcd`.
- **Plain HTTP inside the cell** for etcd and the CheapTable ports until mTLS (M4).

# Deploying CheapTable on AWS

A complete CheapTable cell in one AWS region, run by [Valkvork](https://github.com/VALKV-LABS/valkvork), the Valkv Labs workload orchestrator: one controller per cell and an agent on every VM, driving Docker. Everything lives in [`deploy/aws/`](../deploy/aws); its [README](../deploy/aws/README.md) is the quick reference, and spec [§14](spec.md#14-deployment-on-aws-valkvork) the design.

Two halves, never mixed:

| Half | What | Tool |
|---|---|---|
| **Infrastructure** | VPC over 3 AZs, instances per node class, NLB, IAM, the S3 data bucket, ECR, Valkvork's CA and tokens in SSM | Terraform or OpenTofu in `deploy/aws/*.tf`: `make plan`, `make apply` |
| **Services** | Which CheapTable service runs on which node class, with which image and settings | Valkvork manifests in `deploy/aws/workloads/templates/`: `make deploy` (`valkvork apply`, one at a time, waiting for each) |

Terraform never starts a CheapTable service; a service is always a manifest.

## The cell

```
                 Internet ── *.BASE_DOMAIN ──► NLB :80/:443
                                                 │
        ┌────────────────────────────────────────┼───────────────────────────┐
        │ VPC, 3 AZs                             ▼                           │
        │   edge × 2+         valkv-apg (etcd mode): TLS, auth, routing      │
        │      │                                                             │
        │      ├────► storage × 3+   cheaptable-node, WAL + cache on NVMe    │
        │      │          │  2-of-3 WAL replication across AZs             │
        │      └────► controller     Valkvork controller, cheaptable-control │
        │                 │                                                  │
        │   etcd × 3      ◄──── metadata, leases, proxy config               │
        │                                                                    │
        │   S3 gateway endpoint ──► data bucket (SlateDB per shard)          │
        └────────────────────────────────────────────────────────────────────┘
          operators: Session Manager port forwards only, nothing open inbound
```

| Node class | Count | Default type | Runs | Ports (in the VPC) |
|---|---|---|---|---|
| `controller` | 1 | `t4g.small` | Valkvork controller + agent, `cheaptable-control` | `50051` (agents), `7300` |
| `etcd` | 3, one per AZ | `t4g.small` | `etcd` | `2379`, `2380` |
| `storage` | 3+, round-robin over the AZs | `i4g.large` (instance-store NVMe at `/nvme`) | `cheaptable-node` | `7400`, `7401` |
| `edge` | 2+ | `t4g.small` | `valkv-apg` behind the NLB | `80`, `443` from the NLB |

Nodes boot stock Ubuntu 24.04. User data installs Docker and a pinned Valkvork release (checked against its `SHA256SUMS`), formats the instance-store NVMe on `storage` nodes, and writes each node's AZ to `/etc/cheaptable/node/az` for `CT_AZ`. Nodes get public IPs for outbound traffic only (no NAT gateway, to keep a dev cell cheap); the security groups admit nothing from the internet except 80/443 through the NLB. S3 is reached through a gateway endpoint.

## Prerequisites

- `tofu` ≥ 1.10 (or Terraform, with `TF=terraform`)
- The AWS CLI with the [Session Manager plugin](https://docs.aws.amazon.com/systems-manager/latest/userguide/session-manager-working-with-install-plugin.html), credentials for the target account
- `jq`, and `docker buildx` (to build images)
- The `valkvork` CLI, at the cell's Valkvork version (`valkvork_version`): `cargo install --git https://github.com/VALKV-LABS/valkvork --tag v<version> valkvork-cli`, or `VALKVORK=/path/to/valkvork`

## 1. Infrastructure

```sh
cd deploy/aws
cp terraform.tfvars.example terraform.tfvars    # cell id, region, sizes, access
make init
make plan
make apply                                      # shows the plan, waits for "yes"
```

| Variable | |
|---|---|
| `cell_id`, `aws_region`, `az_count` | Name and place; one cell per environment and region (`az_count` defaults to `3`, or `1` when `single_node = true`) |
| `single_node` | `false`; set `true` for a 1-node dev cell on `controller-0` (defaults to `1` AZ, `t4g.medium`) |
| `architecture` | `arm64` (Graviton, default) or `amd64`; images are built for it |
| `valkvork_version` | The Valkvork release installed on every node |
| `controller`, `etcd`, `storage`, `edge` | Instance types and counts. `storage` needs instance-store NVMe |
| `public_ingress_cidrs` | Who may reach the NLB |
| `admin_cidrs`, `ssh_key_name` | SSH, off by default |
| `data_bucket_force_destroy`, `ecr_force_delete` | Throwaway cells only |

For any shared cell use the S3 backend ([`backend.tf.example`](../deploy/aws/backend.tf.example)): Terraform state holds Valkvork's CA key and tokens.

Pick a region where the VPC resolver answers: nodes need it to reach SSM and register.

### Single-node dev cell

For a low-cost dev cell on one EC2 instance (`controller-0`), use the `*-single` Make targets (`make plan-single`, `make apply-single`, `make images-single`, `make deploy-single`, `make status-single`, `make ui-single`, `make destroy-single`). They run in a separate `single-node` OpenTofu/Terraform workspace so a single-node dev cell can coexist with a full cell, and optionally read [`deploy/aws/single-node.tfvars.example`](../deploy/aws/single-node.tfvars.example) copied to `single-node.tfvars`. Valkvork controller + agent, a 1-member `etcd`, `cheaptable-control`, `cheaptable-node`, and `valkv-apg` all run on `controller-0`, which is attached to the NLB, and `make deploy-single` automatically reads [`deploy/aws/workloads/single-node.env`](../deploy/aws/workloads/single-node.env) so all four containers fit within `t4g.medium` resources. Only Non-HA tables are supported, and all services share one IAM role.

## 2. Images

The manifests pull from the cell's ECR repositories. Two ways to fill them:

**Build from your checkout** (any commit):

```sh
TAG=dev-$(git rev-parse --short HEAD)
make images IMAGE_TAG=$TAG          # builds node, control, compactor for the cell's arch, pushes to ECR
```

**Copy a release** from Docker Hub (multi-arch, nothing to build):

```sh
V=0.1.0
REGION=$(tofu output -json deploy | jq -r .region)
ECR=$(tofu output -json deploy | jq -r .ecr_registry)
PREFIX=$(tofu output -json deploy | jq -r .ecr_prefix)
aws ecr get-login-password --region "$REGION" | docker login --username AWS --password-stdin "$ECR"
for c in node control compactor; do
  docker buildx imagetools create -t "$ECR/${PREFIX}cheaptable-$c:v$V" "docker.io/prabhjot1985/cheaptable-$c:$V"
done
TAG=v$V
```

Tags are immutable: `vX.Y.Z` or `dev-<git sha>`, never `latest`.

## 3. Services

```sh
make deploy-plan IMAGE_TAG=$TAG     # what valkvork would change, per service
make deploy IMAGE_TAG=$TAG          # etcd, cheaptable-control, cheaptable-node, valkv-apg, in order
make status                         # services and nodes
```

`make deploy` fills each template in `workloads/templates/` from the Terraform output `deploy`, [`workloads/values.env`](../deploy/aws/workloads/values.env) and the shell (which wins, for one run), applies it, and waits until it is healthy before the next; a failure stops before touching later services. It first checks every image exists in ECR, so nothing is applied if one is missing. `make deploy SVC=cheaptable-node` applies only that service.

| Value | Default | |
|---|---|---|
| `SERVICES` | `etcd cheaptable-control cheaptable-node valkv-apg` | What and in which order |
| `ETCD_IMAGE`, `APG_IMAGE` | `etcd:v3.5.17`, `valkvlabs/valkv-apg:0.1.6` | `valkv-apg` needs etcd mode: 0.1.6+ |
| `*_CPU`, `*_MEMORY`, `CONTROL_REPLICAS` | Sized for `i4g.large` storage | Lower them for 2 GiB nodes |
| `BASE_DOMAIN` | — | Tenant `T` is served at `T.<BASE_DOMAIN>`; point `*.<BASE_DOMAIN>` (CNAME) at the NLB (`tofu output nlb_dns_name`) |
| `BASE_DOMAIN_TLS` | `http01` | `http01` (a certificate per tenant), `acme` (one wildcard by DNS-01) or `none` |
| `ACME_EMAIL`, `ACME_DIRECTORY_URL` | Let's Encrypt staging | Switch to production once DNS points at the NLB |

## 4. Using the cell

Tenants and tables are created with `cheaptable-ctl` against the controller, through a Session Manager port forward to port `7300` on `controller-0` (`AWS-StartPortForwardingSessionToRemoteHost`):

```sh
alias ctl='cargo run -q -p cheaptable-control --bin cheaptable-ctl --'
ctl list-nodes
ctl create-tenant acme
KEY=$(ctl create-api-key acme --role tenant-admin)
curl -s https://acme.$BASE_DOMAIN/v1/tables -H "x-api-key: $KEY" -d '{"table_name": "events", "shard_count": 6}'
```

Without DNS, test through the NLB with `BASE_DOMAIN_TLS=none` and `curl -k --resolve acme.<BASE_DOMAIN>:443:<nlb ip> …`.

Valkvork itself:

```sh
make ui                                   # https://localhost:50052/ui through a port forward
make vk ARGS='workloads --service cheaptable-node'
make vk ARGS='events --limit 20'
```

## Changes

| Change | How |
|---|---|
| A new CheapTable build or release | Fill ECR (step 2), then `make deploy IMAGE_TAG=<tag>`; Valkvork rolls each service |
| More storage or edge nodes | `storage.count` / `edge.count` in `terraform.tfvars`, `make apply`, then `make deploy` (replicas follow the counts) |
| A new Valkvork release or Ubuntu image | `valkvork_version` / `ami_id`, `make apply` (existing nodes are untouched), then `make roll NODE=<name>` one node at a time: drain, replace, re-register |
| Tear down | `make destroy`. The data bucket and ECR survive unless `data_bucket_force_destroy` / `ecr_force_delete` |

## Limits

- **Controller database on the root volume.** If the controller instance is replaced, Valkvork's desired state is gone; `make deploy` restores it, since the manifests are the source of truth. Running workloads are never stopped by a controller outage.
- **Static etcd membership.** Members are named by private IP; a replaced etcd node needs `etcdctl member remove` / `member add` before `make deploy SVC=etcd`.
- **Plain HTTP inside the cell** for etcd and CheapTable's internal ports unless internal mTLS is configured ([net.md](components/net.md)).
- **No compactor or portal manifests yet.** Nodes compact in-process; add `cheaptable-compactor` (and `--remote-compaction` on nodes) or `cheaptable-portal` as manifests of your own, from the images above.

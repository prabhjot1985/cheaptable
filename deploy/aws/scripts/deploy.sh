#!/usr/bin/env bash
# Deploy CheapTable's services to a Valkvork cell, and build its images.
#
#   1. Read the cell's values from its Terraform output `deploy`.
#   2. Read the admin token and CA from SSM; forward the controller's admin API
#      to localhost:50052 with Session Manager (nothing is open on the nodes).
#   3. For each service in SERVICES: fill workloads/templates/<service>.toml,
#      `valkvork apply` it, and wait until it is healthy before the next one.
#
# Usage:
#   deploy.sh images                  build every binary's image, push to the cell's ECR
#   deploy.sh render  [service...]    fill the templates into .render/ and stop
#   deploy.sh plan    [service...]    valkvork plan for each
#   deploy.sh deploy  [service...]    apply and wait, in order (default: SERVICES)
#   deploy.sh status                  valkvork status and node list
#   deploy.sh cli     <args...>       any valkvork command against the cell
#   deploy.sh ui                      the web UI at https://localhost:50052/ui
#   deploy.sh roll    <node>          drain a node and replace its instance (new AMI / user data)
#
# Settings (environment):
#   TF        tofu or terraform (default: tofu if installed)
#   TF_DIR    the cell's Terraform root (default: this directory's parent)
#   VALUES    the values file (default: workloads/values.env)
#   TEMPLATES the manifest templates (default: workloads/templates)
#   IMAGE_TAG sets CHEAPTABLE_TAG; vX.Y.Z or dev-<git sha>
#   BINARIES  images to build (default: node, control, compactor)
#   VALKVORK  the valkvork CLI (default: on PATH, else ../../../valkvork/target/*/valkvork)
#
# Another Terraform root with the same `deploy` output can reuse this script
# with its own TF_DIR and VALUES.

set -euo pipefail
HERE="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
REPO="$(cd "$HERE/../.." && pwd)"

if [[ -z "${TF:-}" ]]; then TF=tofu; command -v tofu >/dev/null || TF=terraform; fi
TF_DIR="${TF_DIR:-$HERE}"
VALUES_SET="${VALUES+set}"
VALUES="${VALUES:-$HERE/workloads/values.env}"
TEMPLATES="${TEMPLATES:-$HERE/workloads/templates}"
TIMEOUT="${TIMEOUT:-600}"
LOCAL_PORT="${LOCAL_PORT:-50052}"
BINARIES="${BINARIES:-cheaptable-node cheaptable-control cheaptable-compactor}"

die() { echo "error: $*" >&2; exit 1; }
command="${1:-}"; shift || true
[[ -n "$command" ]] || { sed -n '/^# Usage:/,/^# with its own TF_DIR/p' "${BASH_SOURCE[0]}" | sed 's/^# \{0,1\}//'; exit 2; }
[[ -f "$VALUES" ]] || die "no $VALUES"

# ── Values ───────────────────────────────────────────────────────────────────

load_env_file() {
  local line name
  # NAME=value lines; a NAME already set in the shell wins.
  while IFS= read -r line; do
    [[ "$line" =~ ^([A-Z0-9_]+)=(.*)$ ]] || continue
    name="${BASH_REMATCH[1]}"
    [[ -n "${!name+set}" ]] && continue
    eval "export $name=${BASH_REMATCH[2]}"
  done < "$1"
}

load_values() {
  local name outputs
  if outputs="$("$TF" -chdir="$TF_DIR" output -json deploy 2>/dev/null)" && [[ -n "$outputs" && "$outputs" != null ]]; then
    eval "$(jq -r '{
        CELL_ID: .cell_id, REGION: .region, SSM_PREFIX: .ssm_prefix, ZONE: .zone,
        WORKLOADS_SSM: .workloads_ssm,
        CONTROLLER_ID: .controller_id, DATA_BUCKET: .data_bucket, ECR: .ecr_registry,
        ECR_PREFIX: .ecr_prefix, ARCH: .architecture, VPC_CIDR: .vpc_cidr,
        SINGLE_NODE: (.single_node // false),
        ETCD_ENDPOINTS: .etcd_endpoints, ETCD_INITIAL_CLUSTER: .etcd_initial_cluster,
        ETCD_REPLICAS: (.etcd_replicas // 3), ETCD_CLASS: (.etcd_class // "etcd"),
        CONTROL_ENDPOINT: .control_endpoint, CONTROL_CLASS: (.control_class // "controller"),
        STORAGE_REPLICAS: .storage_replicas, STORAGE_CLASS: (.storage_class // "storage"),
        EDGE_REPLICAS: .edge_replicas, EDGE_CLASS: (.edge_class // "edge")
      } | to_entries[] | "export \(.key)=\(.value | tostring | @sh)"' <<<"$outputs")"
  elif [[ "$command" == render ]]; then
    for name in CELL_ID REGION SSM_PREFIX WORKLOADS_SSM ZONE CONTROLLER_ID DATA_BUCKET ECR ECR_PREFIX ARCH VPC_CIDR \
                ETCD_ENDPOINTS ETCD_INITIAL_CLUSTER ETCD_REPLICAS ETCD_CLASS CONTROL_ENDPOINT CONTROL_CLASS \
                STORAGE_REPLICAS STORAGE_CLASS EDGE_REPLICAS EDGE_CLASS; do
      [[ -n "${!name+set}" ]] || export "$name=<$name: after apply>"
    done
  else
    die "$TF_DIR has no output 'deploy': apply the cell first"
  fi

  if [[ "${SINGLE_NODE:-false}" == true && -z "$VALUES_SET" && -f "$HERE/workloads/single-node.env" ]]; then
    load_env_file "$HERE/workloads/single-node.env"
  fi
  load_env_file "$VALUES"

  [[ -z "${IMAGE_TAG:-}" ]] || export CHEAPTABLE_TAG="$IMAGE_TAG"
  case "${CHEAPTABLE_TAG:-}" in
    latest|dev-latest) die "pin an image tag (vX.Y.Z or dev-<sha>), not $CHEAPTABLE_TAG" ;;
  esac
  SVCS="${SVCS:-$SERVICES}"
}

# ── Templates ────────────────────────────────────────────────────────────────
# {{NAME}} becomes $NAME. A line whose NAME is empty is dropped; an empty *_TAG
# or an unset NAME is an error, before anything is applied.

render() {
  local service="$1" template="$TEMPLATES/$1.toml" file="$OUT/$1.toml" name value
  [[ -f "$template" ]] || die "no template $template"
  cp "$template" "$file"
  for name in $(grep -o '{{[A-Z0-9_]*}}' "$template" | tr -d '{}' | sort -u); do
    [[ -n "${!name+set}" ]] || die "$service: $name is not set in $VALUES"
    value="${!name}"
    if [[ -z "$value" && "$name" == *_TAG ]]; then
      die "$service: $name is empty: pass IMAGE_TAG=dev-<sha> or set it in $VALUES"
    elif [[ -z "$value" ]]; then
      sed -i.bak "/{{$name}}/d" "$file"
    else
      value="${value//\\/\\\\}"; value="${value//|/\\|}"; value="${value//&/\\&}"
      sed -i.bak "s|{{$name}}|$value|g" "$file"
    fi
  done
  rm -f "$file.bak"
}

render_into() {   # render_into <dir>
  OUT="$1"; mkdir -p "$OUT"
  for service in $SVCS; do render "$service"; done
}

# ── The controller ───────────────────────────────────────────────────────────

find_cli() {
  if [[ -z "${VALKVORK:-}" ]]; then
    for VALKVORK in valkvork "$REPO/../valkvork/target/release/valkvork" "$REPO/../valkvork/target/debug/valkvork"; do
      command -v "$VALKVORK" >/dev/null && break
    done
  fi
  command -v "$VALKVORK" >/dev/null || die "no valkvork CLI: cargo install --git https://github.com/VALKV-LABS/valkvork valkvork-cli, or set VALKVORK="
}

connect() {
  find_cli
  export VALKVORK_ADDR="https://localhost:$LOCAL_PORT" VALKVORK_ADMIN_TOKEN VALKVORK_CA_FILE
  VALKVORK_CA_FILE="$(mktemp)"
  aws ssm get-parameter --region "$REGION" --name "$SSM_PREFIX/ca_cert" --with-decryption \
    --query Parameter.Value --output text > "$VALKVORK_CA_FILE"
  VALKVORK_ADMIN_TOKEN="$(aws ssm get-parameter --region "$REGION" --name "$SSM_PREFIX/controller/admin_token" \
    --with-decryption --query Parameter.Value --output text)"
  aws ssm start-session --region "$REGION" --target "$CONTROLLER_ID" \
    --document-name AWS-StartPortForwardingSession \
    --parameters "portNumber=50052,localPortNumber=$LOCAL_PORT" </dev/null >/dev/null 2>&1 &
  FORWARD_PID=$!
  disown "$FORWARD_PID"
  trap 'kill $FORWARD_PID 2>/dev/null || true; pkill -f "localPortNumber.*$LOCAL_PORT" 2>/dev/null || true; rm -f "$VALKVORK_CA_FILE"; [[ -n "${RUN_DIR:-}" ]] && rm -rf "$RUN_DIR"; true' EXIT
  local err
  for _ in $(seq 30); do
    if err="$("$VALKVORK" node list 2>&1 >/dev/null)"; then return 0; fi
    sleep 1
  done
  die "cannot reach the controller ($CONTROLLER_ID) through the port forward: $err"
}

vk() { "$VALKVORK" "$@"; }

wait_until_healthy() {
  local service="$1" start=$SECONDS s target version rollout ready
  while (( SECONDS - start < TIMEOUT )); do
    if ! s="$(vk -o json status 2>/dev/null | jq -e --arg id "$service" '.services[] | select(.service_id == $id)')"; then
      echo "    $service: no status yet"; sleep 10; continue
    fi
    target="$(jq -r .target_replicas <<<"$s")"
    version="$(jq -r .version <<<"$s")"
    rollout="$(jq -r '.rollout_status // "NONE"' <<<"$s")"
    [[ "$rollout" != HALTED ]] || { echo "    $service: rollout HALTED"; return 1; }
    ready="$(vk -o json workloads --service "$service" | jq --argjson v "$version" \
      '[.[] | select(.service_version == $v and .status == "RUNNING" and (.health == "" or .health == "HEALTHY"))] | length')"
    echo "    $service: $ready/$target ready, rollout $rollout"
    if (( ready >= target )) && [[ "$rollout" != IN_PROGRESS ]]; then return 0; fi
    sleep 10
  done
  echo "    $service: not healthy after ${TIMEOUT}s"
  return 1
}

check_images() {
  local image repo tag missing=""
  for image in $(sed -nE 's/^image[[:space:]]*=[[:space:]]*"([^"]+)".*/\1/p' "$OUT"/*.toml | sort -u); do
    [[ "$image" == "$ECR/"* ]] || continue
    repo="${image#"$ECR/"}"; tag="${repo##*:}"; repo="${repo%:*}"
    aws ecr describe-images --region "$REGION" --repository-name "$repo" --image-ids imageTag="$tag" >/dev/null 2>&1 \
      || missing+=$'\n'"  $repo:$tag"
  done
  [[ -z "$missing" ]] || die "not in ECR, so nothing was applied (make images IMAGE_TAG=...):$missing"
}

# ── Commands ─────────────────────────────────────────────────────────────────

cmd_images() {
  [[ -n "${CHEAPTABLE_TAG:-}" ]] || die "IMAGE_TAG is required, e.g. IMAGE_TAG=dev-$(git -C "$REPO" rev-parse --short HEAD)"
  local platform="linux/${ARCH:-arm64}" bin
  [[ -z "$(git -C "$REPO" status --porcelain -- crates proto Cargo.toml Cargo.lock Dockerfile)" ]] \
    || echo "warning: uncommitted changes are in this build, but not in its tag" >&2
  aws ecr get-login-password --region "$REGION" | docker login --username AWS --password-stdin "$ECR"
  for bin in $BINARIES; do
    echo "==> $ECR/$ECR_PREFIX$bin:$CHEAPTABLE_TAG ($platform)"
    docker buildx build --platform "$platform" --build-arg BIN="$bin" \
      -t "$ECR/$ECR_PREFIX$bin:$CHEAPTABLE_TAG" --push "$REPO"
  done
}

cmd_render() { rm -rf "$HERE/.render"; render_into "$HERE/.render"; echo "==> $OUT/"; }

cmd_plan() {
  RUN_DIR="$(mktemp -d)"; render_into "$RUN_DIR"
  connect
  for service in $SVCS; do echo "==> plan $service"; vk plan -f "$OUT/$service.toml"; done
}

cmd_deploy() {
  RUN_DIR="$(mktemp -d)"; render_into "$RUN_DIR"
  check_images
  connect
  for service in $SVCS; do
    echo "==> apply $service"
    vk apply -f "$OUT/$service.toml"
    if ! wait_until_healthy "$service"; then
      vk status "$service" || true
      vk workloads --service "$service" || true
      die "$service did not become healthy; the services after it were not touched"
    fi
  done
  echo "==> $CELL_ID deployed: $SVCS"
}

cmd_status() { connect; vk status; echo; vk node list; }
cmd_cli()    { connect; vk "$@"; }

cmd_ui() {
  connect
  echo "==> https://localhost:$LOCAL_PORT/ui"
  echo "    token: aws ssm get-parameter --region $REGION --with-decryption --name $SSM_PREFIX/controller/admin_token"
  echo "    Ctrl-C to stop."
  # The forward is disowned, so `wait` would return at once: poll it.
  while kill -0 "$FORWARD_PID" 2>/dev/null; do sleep 2; done
  die "the port forward ended"
}

# Drain the node's workloads, replace its instance (current AMI and user
# data), and wait until the new node registers.
cmd_roll() {
  local node="${1:?node required, e.g. storage-1}" ip id
  ip="$("$TF" -chdir="$TF_DIR" output -json private_ips | jq -r --arg n "$node" '.[$n] // empty')"
  [[ -n "$ip" ]] || die "no node $node in $TF_DIR"
  [[ "$node" != controller-* ]] || die "the controller is replaced with \`$TF apply -replace\` by hand: it holds the cell's state"
  connect
  id="$(vk -o json node list | jq -r --arg ip "$ip" '.[] | select(.ip_address == $ip and .status == "HEALTHY") | .node_id' | head -1)"
  if [[ -n "$id" ]]; then
    echo "==> drain $node ($id)"; vk node drain "$id"
    for _ in $(seq 60); do
      [[ "$(vk -o json node list | jq -r --arg id "$id" '.[] | select(.node_id == $id) | .workload_count')" == 0 ]] && break
      sleep 10
    done
  fi
  # REPLACE_ADDR and TF_APPLY_ARGS let another Terraform root name its own.
  # shellcheck disable=SC2086
  "$TF" -chdir="$TF_DIR" apply -replace="${REPLACE_ADDR:-aws_instance.node[\"$node\"]}" ${TF_APPLY_ARGS:-}
  echo "==> $node replaced; once it shows HEALTHY in \`make status\`: valkvork node remove $id"
}

load_values
case "$command" in
  images)  cmd_images ;;
  render)  SVCS="${*:-$SVCS}"; cmd_render ;;
  plan)    SVCS="${*:-$SVCS}"; cmd_plan ;;
  deploy)  SVCS="${*:-$SVCS}"; cmd_deploy ;;
  status)  cmd_status ;;
  cli)     cmd_cli "$@" ;;
  ui)      cmd_ui ;;
  roll)    cmd_roll "$@" ;;
  *)       die "unknown command $command" ;;
esac

#!/usr/bin/env bash
# Runs at every boot (cheaptable-valkvork-bootstrap.service), so a reboot or a
# rotated secret needs nothing but a restart of this unit:
#   1. instance-store NVMe -> /nvme (storage nodes; it is blank after a stop/start)
#   2. Valkvork secrets from SSM <SSM_PREFIX>/ (retried while the role propagates)
#   3. /etc/valkvork.d/{controller,agent}.toml, checked with --check-config
#   4. (re)start the node's roles: the controller first
# Settings: /etc/cheaptable/valkvork.env, written once by user data.
set -euo pipefail
# shellcheck disable=SC1091
. /etc/cheaptable/valkvork.env

AWS=/snap/bin/aws
CONF=/etc/valkvork.d
SEC=$CONF/secrets
log() { echo "cheaptable-bootstrap: $*"; }
die() { log "error: $*"; exit 1; }
has_role() { [[ ",$ROLES," == *",$1,"* ]]; }

# ── 1. Instance-store NVMe ───────────────────────────────────────────────────
if [[ "$NVME" == true ]] && ! mountpoint -q /nvme; then
  dev="$(lsblk -dpno NAME,MODEL | awk '/Instance Storage/ {print $1; exit}')"
  [[ -n "$dev" ]] || die "NVME=true but this instance type has no instance-store NVMe"
  if ! blkid "$dev" >/dev/null 2>&1; then
    log "formatting $dev (xfs)"
    mkfs.xfs -f -L ct-nvme "$dev"
  fi
  mkdir -p /nvme
  mount -o noatime "$dev" /nvme
  log "mounted $dev on /nvme"
fi

# ── 2. Secrets ───────────────────────────────────────────────────────────────
install -d -m 0750 -o root -g valkvork "$CONF" "$SEC"
fetch() {   # fetch <ssm name> <file> [optional]
  local value
  if ! value="$("$AWS" ssm get-parameter --region "$REGION" --with-decryption \
      --name "$SSM_PREFIX/$1" --query Parameter.Value --output text 2>/dev/null)"; then
    [[ "${3:-}" == optional ]] && return 1
    die "cannot read $SSM_PREFIX/$1"
  fi
  (umask 027; printf '%s\n' "$value" > "$2.tmp")
  chgrp valkvork "$2.tmp"
  mv "$2.tmp" "$2"
}
for attempt in $(seq 1 30); do
  fetch ca_cert "$SEC/ca.pem" optional && break
  (( attempt < 30 )) || die "cannot read $SSM_PREFIX/ca_cert"
  log "waiting for SSM access ($attempt)"; sleep 5
done
fetch join_token "$SEC/join-token"
if has_role controller; then
  fetch controller/cert "$SEC/controller.pem"
  fetch controller/key "$SEC/controller.key"
  fetch controller/admin_token "$SEC/admin-token"
fi
registry_auth_line=""
if fetch registry_auth "$CONF/registry-auth.json" optional; then
  chmod 0600 "$CONF/registry-auth.json"
  registry_auth_line="registry_auth_file = \"$CONF/registry-auth.json\""
fi

# ── 3. Configuration ─────────────────────────────────────────────────────────
imds() {
  local token
  token="$(curl -fsS -X PUT http://169.254.169.254/latest/api/token -H 'X-aws-ec2-metadata-token-ttl-seconds: 60')"
  curl -fsS -H "X-aws-ec2-metadata-token: $token" "http://169.254.169.254/latest/meta-data/$1"
}
ADVERTISE_IP="$(imds local-ipv4)"

if has_role controller; then
  install -d -m 0750 -o valkvork -g valkvork /data/valkvork /data/valkvork/db
  cat > "$CONF/controller.toml" <<TOML
agent_listen_addr   = "0.0.0.0:50051"
metrics_listen_addr = "0.0.0.0:9400"
admin_listen_addr   = "127.0.0.1:50052"   # Session Manager port forward only

tls_cert_file    = "$SEC/controller.pem"
tls_key_file     = "$SEC/controller.key"
join_token_file  = "$SEC/join-token"
admin_token_file = "$SEC/admin-token"

database_path = "/data/valkvork/db/valkvork.db"

[ui]
enabled = true
TOML
  /usr/local/bin/valkvork-controller --config "$CONF/controller.toml" --check-config

  # For an operator on the node: sudo -i; set -a; . /etc/valkvork.d/cli.env
  (umask 077; cat > "$CONF/cli.env" <<CLI
VALKVORK_ADDR=https://localhost:50052
VALKVORK_CA_FILE=$SEC/ca.pem
VALKVORK_ADMIN_TOKEN=$(cat "$SEC/admin-token")
CLI
  )
fi

if has_role agent; then
  ncpu="$(nproc)"
  mem_mib="$(awk '/MemTotal/ {print int($2 / 1024)}' /proc/meminfo)"
  reserved_mem=$(( mem_mib / 10 > 384 ? mem_mib / 10 : 384 ))
  reserved_cpu="$(awk -v n="$ncpu" 'BEGIN { printf "%.2f", (n <= 2 ? 0.2 : 0.1 + n * 0.05) }')"

  {
    cat <<TOML
controller_endpoint = "$CONTROLLER_ENDPOINT"
tls_domain          = "$TLS_DOMAIN"
ca_file             = "$SEC/ca.pem"
join_token_file     = "$SEC/join-token"

node_class   = "$NODE_CLASS"
advertise_ip = "$ADVERTISE_IP"

runtime             = "docker"
docker_socket       = "/var/run/docker.sock"
data_dir            = "/var/lib/valkvork"
metrics_listen_addr = "127.0.0.1:9401"
$registry_auth_line

[reserved]
cpu    = $reserved_cpu
memory = "${reserved_mem}MiB"

[secrets]
aws_cli   = "$AWS"
file_dirs = ["/etc/cheaptable/node"]
TOML
    # name=/path[:ro][:uid=N][:gid=N][:mode=NNNN], comma separated
    IFS=',' read -ra volumes <<< "$HOST_VOLUMES"
    for v in "${volumes[@]+"${volumes[@]}"}"; do
      [[ -n "$v" ]] || continue
      name="${v%%=*}"; rest="${v#*=}"; path="${rest%%:*}"
      ro=false uid="" gid="" mode=""
      IFS=':' read -ra opts <<< "${rest#"$path"}"
      for o in "${opts[@]+"${opts[@]}"}"; do
        case "$o" in
          ro) ro=true ;; uid=*) uid="${o#uid=}" ;; gid=*) gid="${o#gid=}" ;; mode=*) mode="${o#mode=}" ;;
        esac
      done
      mkdir -p "$path"
      echo
      echo "[host_volumes.$name]"
      echo "path      = \"$path\""
      echo "read_only = $ro"
      if [[ -n "$uid" ]]; then echo "owner     = \"$uid${gid:+:$gid}\""; fi
      if [[ -n "$mode" ]]; then echo "mode      = \"$mode\""; fi
    done
  } > "$CONF/agent.toml"
  /usr/local/bin/valkvork-agent --config "$CONF/agent.toml" --check-config
fi

# ── 4. Start ─────────────────────────────────────────────────────────────────
# Restarting the agent leaves running containers alone; it re-adopts them.
if has_role controller; then systemctl enable valkvork-controller; systemctl restart valkvork-controller; fi
if has_role agent;      then systemctl enable valkvork-agent;      systemctl restart valkvork-agent; fi
log "started: $ROLES (class $NODE_CLASS, $ADVERTISE_IP)"

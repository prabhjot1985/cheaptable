# `cheaptable-ctl`

The operator CLI for `cheaptable-control`. It is a second binary of the `cheaptable-control` crate and ships in the `cheaptable-control` image:

```sh
cargo run -q -p cheaptable-control --bin cheaptable-ctl -- list-nodes
docker run --rm --network host --entrypoint cheaptable-ctl prabhjot1985/cheaptable-control:latest list-nodes
```

`--control` (`CT_CONTROL_ENDPOINT`) points it at any controller (default `http://127.0.0.1:7300`); writes that reach a follower are retried once against the leader it names. With `--tls-ca/--tls-cert/--tls-key` it speaks mutual TLS ([net.md](net.md)).

## Commands

| Area | Command | Does |
|---|---|---|
| Tenants | `create-tenant <id> [--tier shared\|dedicated] [--max-wcu N] [--max-rcu N] [--max-tables N] [--max-shards N] …` | Create a tenant with quotas (unset = unlimited; rates per second for the whole fleet), optionally with JWT settings |
| | `get-tenant`, `list-tenants`, `update-tenant [--suspend\|--resume] …`, `delete-tenant` | `--max-*` on update replace all quotas |
| | `tenant-usage <id>` | Tables, shards and bytes stored in S3, against the quotas |
| API keys | `create-api-key <tenant> --role read-only\|read-write\|tenant-admin [--expires-at-ms MS]` | Prints the key once; only its hash is kept |
| | `list-api-keys <tenant>`, `revoke-api-key <tenant> <key_id>` | |
| Tables | `create-table --tenant T --table N [--mode ha\|non-ha] [--shards N] [--wal-sync fsync\|buffered] [--default-ttl-sec S] [--tag k=v]` | `--shards 0` = default (3 HA, 1 Non-HA); `--wal-sync` is Non-HA only |
| | `get-table`, `list-tables [--prefix P]`, `update-table [--default-ttl-sec S] [--idle-park-after-sec S]`, `delete-table [--if-exists]` | |
| | `shard-map --tenant T --table N` | Each shard's range, epoch, primary and backups |
| Nodes | `list-nodes [--az AZ]` | |
| | `drain-node <node> [--timeout S] [--force]` | Move every shard off a node (timeout default 60 s); graceful unless `--force` |
| | `undrain-node <node>` | Return it to service |
| | `force-failover <table_id> <shard_id> [--to <node>]` | Fail an HA shard over now (no acknowledged write is lost): the longest log becomes primary, `--to` if its log is as long |

`cheaptable-ctl --help` and `cheaptable-ctl <command> --help` list every option.

## Examples

```sh
ctl() { cargo run -q -p cheaptable-control --bin cheaptable-ctl -- "$@"; }

ctl create-tenant acme --max-wcu 500 --max-rcu 2000
KEY=$(ctl create-api-key acme --role tenant-admin)
ctl create-table --tenant acme --table orders --mode ha --shards 6
ctl shard-map --tenant acme --table orders
ctl drain-node node-1 --timeout 60
ctl undrain-node node-1
```

# `cheaptable-net`

Internal transport between CheapTable processes (spec §8.2): the node's and controller's listeners, and the gRPC channels between them (controller → node, node → node for replication and fencing, CLI and portal → controller).

## Mutual TLS

With TLS configured, every internal connection is mutual TLS: the server presents its certificate and requires one from the client, both signed by the cluster's internal CA. Certificates name the service, not the host: peers are addressed by IP and port, so the name every internal certificate carries (`--tls-server-name`, default `cheaptable.internal`) is checked instead. Without TLS, everything is plain text (the local stack, tests, a single trusted host).

The proxy reaches nodes and controllers the same way once the controller publishes its client certificate (`--apg-client-cert-file`, `--apg-client-key-file`, `APG_SECRET_KEY`; see [control.md](control.md#configuration)).

## Flags

Shared by `cheaptable-node`, `cheaptable-control`, `cheaptable-portal` and `cheaptable-ctl`:

| Flag | Env | |
|---|---|---|
| `--tls-ca` | `CT_TLS_CA` | Internal CA certificate (PEM); peers must present certificates it signed. Requires the next two |
| `--tls-cert` | `CT_TLS_CERT` | This process's certificate (PEM), carrying the server name |
| `--tls-key` | `CT_TLS_KEY` | Its private key |
| `--tls-server-name` | `CT_TLS_SERVER_NAME` | Default `cheaptable.internal` |

Rustls with `aws-lc-rs`; no OpenSSL.

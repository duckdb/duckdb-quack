# Quack server container image

`quack-server.sh` starts a DuckDB CLI as a Quack server, configured entirely through environment variables. The
`Containerfile` packages it on Alpine with the DuckDB v2.0.1 release and its `quack` extension, and `compose.yaml` runs it.

## Quick start

```shell
cd oci
mkdir -p data                              # attached databases live here; must be writable by uid 1000
openssl rand -hex 32 > quack_token
DUCKDB_ATTACH='test.db,other*.db' docker compose up -d --build
```

Connect from any DuckDB with the quack extension:

```sql
CREATE SECRET (TYPE quack, TOKEN '<contents of quack_token>');
ATTACH 'quack:localhost' AS remote;
SHOW ALL TABLES;
```

## Configuration

| Variable | Meaning |
|---|---|
| `QUACK_TOKEN` / `QUACK_TOKEN_FILE` | Required, exactly one. The file form suits container secrets. |
| `QUACK_DISABLE_SSL` | Required. `true` serves plain HTTP, `false` serves HTTPS. |
| `QUACK_LISTEN` | Listen address, default `quack:localhost:9494` (`quack:0.0.0.0:9494` in the image). |
| `QUACK_ALLOW_OTHER_HOSTNAME` | Allow listening on non-localhost addresses (`true` in the image). |
| `QUACK_SSL_CERT_FILE`, `QUACK_SSL_KEY_FILE` | Certificate and key for HTTPS; without them a self-signed pair is generated. |
| `DUCKDB_DATABASE` | Main database file. Without it the main database is in-memory. |
| `DUCKDB_ATTACH` | Comma-separated files or globs to attach, relative to `/data`. Globs that match nothing are skipped. |
| `QUACK_EXTENSION` | What to `LOAD`, default `quack`; a path loads a locally built extension. |
| `DUCKDB_ALLOW_UNSIGNED_EXTENSIONS` | Start the CLI with `-unsigned`, needed for locally built extensions. |
| `DUCKDB_CLI` | CLI binary, default `duckdb`. |

Every other variable becomes a `SET GLOBAL` on the server:

- `QUACK_<NAME>` sets `quack_<name>`, e.g. `QUACK_ENABLE_RECONNECTS=true`.
- `WHOAMI_<NAME>` sets `whoami_<name>`, e.g. `WHOAMI_REGION=eu-west-1`.
- `DUCKDB_<NAME>` sets the DuckDB setting `<name>`, e.g. `DUCKDB_MEMORY_LIMIT=4GB`.

An unknown setting stops the server at startup, as does any other failing statement.

## HTTPS

With `QUACK_DISABLE_SSL=false` the server logs its certificate fingerprint at startup. Clients pin it:

```sql
CREATE SECRET (TYPE quack, TOKEN '...', SSL_FINGERPRINT '67:05:...');
```

A generated certificate lives in the container's home directory and changes when the container is recreated; mount a
fixed pair and set `QUACK_SSL_CERT_FILE`/`QUACK_SSL_KEY_FILE` to keep the fingerprint stable.

## Podman

With rootless podman and [podman-compose](https://github.com/containers/podman-compose) (1.1 or later), add
`compose.podman.yaml`, which maps the container user to yours and skips the pod:

```shell
DUCKDB_ATTACH='test.db,other*.db' podman-compose -f compose.yaml -f compose.podman.yaml up -d --build
```

## Without a container

The script itself only needs a POSIX shell and a DuckDB CLI:

```shell
QUACK_TOKEN=secret123 QUACK_DISABLE_SSL=true DUCKDB_ATTACH='*.db' ./quack-server.sh
```

On `SIGTERM` or `SIGINT` it sends `.quit` to the CLI, so databases are checkpointed and closed cleanly.

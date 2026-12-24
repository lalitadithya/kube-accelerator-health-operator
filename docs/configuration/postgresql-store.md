# PostgreSQL Store Configuration

## Overview

In the PostgreSQL mode, the apiserver keeps the `Incident`s and the `IncidentReport`s in a PostgreSQL server of your
own. This document describes the values and the flags of the mode. See [Storage Modes](../external-datastore.md) for
how the database modes work.

## Requirements

- PostgreSQL 14 or later.
- Up to 27 connections for each apiserver replica, and one more for each watch of the `IncidentReport`s: up to 37
  with the default `apiserver.history.maxWatches` of 10. Set `max_connections` of the server for
  `apiserver.autoscaling.maxReplicas`.
- The right `CREATE` on the database, or on a schema that exists.

At its start, the apiserver makes its schema when it is absent, and its tables. From PostgreSQL 15, the schema
`public` gives the right `CREATE` only to the owner of the database. Thus give the user a schema of its own:

```sql
CREATE ROLE apiserver LOGIN;
CREATE SCHEMA accelerator_health AUTHORIZATION apiserver;
```

## Configuration Reference

```yaml
apiserver:
  postgresql:
    enabled: true
    uriSecret:
      name: postgresql-uri
      key: uri
    tlsSecret:
      name: postgresql-tls
      clientCertificate: true
    schema: accelerator_health
    sslmode: verify-full
    timeout: 10s
```

| Value | Flag | Description |
| --- | --- | --- |
| `enabled` | `--postgresql-uri-file` | Turn on the PostgreSQL mode. The flag names the file of the connection string. |
| `uriSecret.name`, `uriSecret.key` | `--postgresql-uri-file` | The Secret with the connection string of PostgreSQL, and its key. |
| `tlsSecret.name` | `--postgresql-ca-file` | The Secret with the TLS files of PostgreSQL: `ca.crt`, and `tls.crt` and `tls.key`. Empty for no TLS files. |
| `tlsSecret.clientCertificate` | `--postgresql-cert-file`, `--postgresql-key-file` | True: the Secret has `tls.crt` and `tls.key`, the client certificate of the user. |
| `schema` | `--postgresql-schema` | The schema of the apiserver. |
| `sslmode` | `--postgresql-sslmode` | The `sslmode` of the connections. |
| `timeout` | `--postgresql-timeout` | The longest time of one operation on PostgreSQL. |

Use one database mode at a time. The chart refuses both modes.

### The Connection String

The connection string comes from a file, because it can hold a password. It has the host, the database, the user, and
the password for a password authentication. It has no TLS parameter: the flags set them.

```text
postgresql://apiserver:<password>@postgresql.database.svc:5432/accelerator_health
```

The apiserver also takes a string of `key=value` pairs. A connection string that sets `sslmode`, `sslrootcert`,
`sslcert`, `sslkey`, `connect_timeout` or `idle_in_transaction_session_timeout` stops the start. The apiserver sets
them from its flags.

### TLS and the Authentication

| `sslmode` | TLS |
| --- | --- |
| `verify-full` | TLS, with a check of the CA and of the host name. The chart default. |
| `verify-ca` | TLS, with a check of the CA. |
| `require` | TLS. With a CA file, a check of the CA, as `verify-ca`. With no CA file, no check of the certificate. |
| `prefer`, `allow` | TLS or no TLS. `prefer` tries TLS first, and `allow` tries no TLS first. |
| `disable` | No TLS. Set no `tlsSecret`. |

The apiserver has no default `sslmode`, because `allow` and `prefer` can connect with no TLS. Choose the mode. The
chart default is `verify-full`.

The Secret of `tlsSecret.name` holds the CA of the server certificate in `ca.crt`. With `tls.crt` and `tls.key`, the
apiserver sends this client certificate. Thus the server can ask for the password, the client certificate, or both.
The apiserver reads the TLS files again for each new connection.

With no TLS files, a connection uses the files of `~/.postgresql`. The image of the apiserver has none, so set
`tlsSecret` for a server with TLS.

## The Data

Each resource has three tables in the schema of the apiserver:

| Table | Content |
| --- | --- |
| `<resource>_meta` | The revision counter of the resource. |
| `<resource>_objects` | The current object of each key. |
| `<resource>_events` | One event for each write, for the watches. |

Each write is one transaction: it increments the counter, compares and swaps the object, adds its event and notifies.
A watch waits for a notification on a `LISTEN` connection of its own, with no poll: the watch cache of the `Incident`s,
and each watch of the `IncidentReport`s. Each apiserver deletes the events older than 5 minutes once a minute.

PostgreSQL ends the transaction of a frozen apiserver after the timeout of the client.

## Metrics

The storage metrics have the prefix `accelerator_health_storage_`, and the PostgreSQL metrics have the prefix
`accelerator_health_postgresql_`. See [Metrics](../METRICS.md#postgresql).

# Changelog

## Unreleased

- The engines can send OpenTelemetry traces and metrics over OTLP, with `--telemetry` or
  `MAAS_TELEMETRY=1` and the new `telemetry` extra (`pip install "maas-engine[telemetry]"`).
  It is off by default, and the engine then behaves, logs, acknowledges and publishes as
  before. The destination and identity come from `OTEL_EXPORTER_OTLP_ENDPOINT`,
  `OTEL_EXPORTER_OTLP_PROTOCOL`, `MAAS_DEPLOYMENT` and `MAAS_INSTANCE_ID`, the same as
  the collectors. A `process <queue>` span continues the producer's trace from the AMQP
  headers, the body being untouched, and holds `opensearch.connect`,
  `engine.run <ENGINE_ID>`, `engine.load_input`, `engine.bulk`, the OpenSearch requests,
  including those of the `parallel_bulk` threads, and the `publish <exchange>` of the
  reports. Every message gets an outcome (`ack`, `requeue`, `reject`) and a reason.
  The metrics cover consumed messages, processing and run durations, documents written,
  input and missing documents, reported documents, published and returned reports and
  the OpenSearch time per engine. The flow-map topology is declared from the `amqp`
  configuration (in-routes and nodes), from the reports seen at run time (observed
  out-routes), and from an optional `OUTPUT_ROUTES` class attribute. The statistics log
  line is unchanged. See `docs/telemetry.md`.
- `maas_publish_message` marks the messages it publishes with the header
  `maas.replay=true`.

## Version 3.3.1

- `DataEngine` reports an update written to an index other than the document's
  partition index. When the partition field of a stored document changes (a quality
  disclaimer revised in a later month than its first version), the update stays in
  the index of the first version: the bulk result named that index, `report()` had
  registered the partition index, and the report was dropped with a debug line only.
  `report()` now registers both, and the report's `document_indices` names the index
  the bulk wrote to, so the next engine reads the document where it is.

## Version 3.3.0

- Engine configurations in OpenSearch (see [docs/engine-config.md](docs/engine-config.md)):
  the index `maas-engine-config` keeps every version of each configuration file, tagged
  with the services that load it (`*` for every service), with tombstones and rollbacks.
  `maas_engine.config.store.EngineConfigStore` is its only writer; the admin CLI is
  `python -m maas_engine.cli.config`.
- `--config-backend opensearch` (`CONFIG_BACKEND`) with `--config-service`
  (`CONFIG_SERVICE`): the engine loads the files the index serves to its service and
  checks the index every `--config-refresh-period` seconds (300). A change it can load
  makes it exit with 75 for swarm to restart it; a change it cannot load is rejected and
  it keeps running. At startup, it falls back to the versions it last ran on when the
  current ones cannot be loaded, and waits for a configuration, health check up, when it
  has none. `file` stays the default.
- Each engine service writes its entry of the `maas-engine-catalogue` index: its engines,
  the document classes of its model, the versions it loaded and the last it rejected.
- `Engine.registered()` and `Engine.load_config_sources()`.
- `QueryEngine` honours `output_document_class`: the reports carry that class, and their
  `document_indices` are dropped so the consumer reads the class's own index.
- Reports carry an `exchange`. A raw routing key (containing `raw`) goes to
  `collect-exchange` when the engine's config declares that exchange. Otherwise the
  report goes to `etl-exchange` and a warning is logged.
- A `QUERY_ENGINE` service must declare `collect-exchange` in its `amqp` list to replay
  raw data.
- Set `output_routing_key` whenever `output_document_class` is set. Without it, the
  report keeps the scanned class's action under the new class.
- maas-engine now requires maas-model 3.2.0.
- Rollout order: engines must run maas-engine 3.3.0 (maas-model 3.2.0) before any
  producer sends `output_document_class`. Older engines build the payload with
  `PAYLOAD_MODEL(**body)` and reject unknown keys.
- The declaration a `QUERY_ENGINE` service needs to replay raw data, in its `amqp` list:
  `{"name": "collect-exchange", "queues": []}`.
- `QueryEngine` chunks its reports by the message's `chunk_size` when it is set, so a
  replay of more than 10,000 ids no longer reaches the consolidators as one message.

## Version 3.2.0

- New replay worker, `python -m maas_engine.replay` (or `maas_replay`): it takes replay
  requests (an interface and a window) from RabbitMQ, runs a command as a child process
  under a deadline, and keeps the outcome in an operation record in OpenSearch (RUNNING,
  then DONE or FAILED). It is the "recollect" pattern of the download-manager and of the
  maas-collector operator, once, and knows nothing about collectors: a handler class
  named in the configuration prepares each replay and builds its command. See
  [docs/replay.md](docs/replay.md).
- It takes the engine's connection options, including the OpenBao ones, and its health
  check, but not its consumer: a replay lasts hours, longer than a consumer can hold a
  message, so a lane polls, acknowledges on receipt and holds no connection while the
  child runs.

## Version 3.1.0

- The OpenSearch and AMQP connections can be read from OpenBao or HashiCorp Vault. Set
  `ES_VAULT_PATH` (`--es-vault-path`) and `AMQP_VAULT_PATH` (`--amqp-vault-path`) to the
  path of a KV version 2 secret holding the connection's `url` and, when the service
  needs them, its `username` and `password`. The secret then replaces `ES_URL`,
  `ES_USERNAME` and `ES_PASSWORD`, or their `AMQP_*` counterparts. maas-collector 3.11.0
  and later read the same secrets, so a stack keeps each password in one place instead
  of its compose files. See [docs/vault.md](docs/vault.md).
- Without a vault path, a connection comes from the environment variables as before.
  One connection can come from the vault and the other from the environment.
- New settings to reach the vault, each with a matching `--vault-*` option:
  `VAULT_ADDR`, `VAULT_KV_MOUNT` (the KV mount holding the secrets, default `secret`),
  `VAULT_AUTH_METHOD` (`approle`, the default, or `token`), `VAULT_ROLE_ID`,
  `VAULT_SECRET_ID_FILE` and `VAULT_TOKEN_FILE`. Without `VAULT_TOKEN_FILE`, the `token`
  method uses `VAULT_TOKEN`. TLS verification of the vault follows `VAULT_CACERT` or
  `VAULT_CAPATH`.
- Every command that opens these connections reads the vault the same way: the engine
  (`python -m maas_engine`), `maas_engine_cli`, `maas_migrate` and the other migrations
  run through `migration_main()`, and the queue utilities `maas_delete_all_queues`,
  `maas_backup_queue` and `maas_publish_message`.
- The connections are read once, at startup. To rotate a password, write a new version
  of the secret, then restart the services that use it, for example with
  `docker service update --force`.
- A command stops at startup, with an error that never shows a secret value, when the
  vault settings are incomplete (like a missing `VAULT_ADDR` or `VAULT_ROLE_ID`), the
  vault is unreachable or refuses the login or the read, or the secret is missing or has
  no `url`.
- `ES_URL`, `ES_USERNAME` and `ES_PASSWORD` (`AMQP_*` alike) still set next to a vault
  path are ignored, with a warning that names them but never their values. Remove them
  once the secrets are in the vault, and rotate the passwords they held in plain text.
- The vault client follows `https_proxy` and `http_proxy`. When the engine runs behind
  an egress proxy, add the vault host to `NO_PROXY` and `no_proxy`. Otherwise the vault
  calls go through the proxy, which usually refuses port 8200, and the engine fails at
  startup with a `ProxyError`.
- `maas_migrate` no longer logs the OpenSearch password: with `-v` or `-vv`, it printed
  the connection url with the password in clear. The password now shows as `**`, also
  when it is written straight into `ES_URL`, unless a username or password set in the
  environment holds an unencoded `/`, `?` or `#`, as the next item explains.
- The username and password stored in the vault may contain any character, like `/`,
  `#` or `%`: the engine percent-encodes them in the connection url, as maas-collector
  3.11.0 does. `ES_URL`, `ES_USERNAME`, `ES_PASSWORD` and their `AMQP_*` counterparts
  are still used as they are, so a special character there still has to be
  percent-encoded by hand, like `/` as `%2F` and `%` as `%25`. Otherwise a `/`, `?` or
  `#` in the password makes the OpenSearch or AMQP client fail with
  `ValueError: Port could not be cast to integer value as '…'`, which quotes the start
  of the password, and `maas_migrate -v` logs all of it first.
- New requirement: maas-model 3.1.0 or a later 3.x, with its `vault` extra
  (`maas-model[vault]>=3.1.0.dev0,<4`). maas-model 3.1.0 is the first release with the
  vault client, and the `vault` extra installs `hvac`. The `.dev0` in the bound lets pip
  also install the maas-model development builds made after 3.1.0 (3.1.0.post1.devN)
  from the Nexus dev index, which holds no releases.
- Projects that build their own argument parser from `es_parser()` or `amqp_parser()`
  (or both), instead of `engine_parser()`, must add `vault_parser()` to its parents:
  `es_parser()` now takes `--es-vault-path` and `amqp_parser()` `--amqp-vault-path`, and
  without `vault_parser()` a set vault path fails with an `AttributeError` on
  `vault_addr`. maas-cds 2.16.0 adds it to the parser of satruman.

Earlier versions are only recorded in the git history.

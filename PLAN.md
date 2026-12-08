# Plan: AMQP 1.0 messages across RabbitMQ federation

## Questions

1. RabbitMQ federation links talk AMQP 0.9.1 between brokers. Is there any AMQP 1.0 federation link?
2. If an application publishes with AMQP 1.0 to one broker and a consumer on a federated broker reads with AMQP 1.0, what is lost or changed in the hop? In particular, do the `x-opt-delivery-time` message annotation and the message properties survive?

Target version is RabbitMQ 4.3, with an easy comparison against the latest 4.x.

## Evidence labels

Every factual statement in this plan, and later in the README, carries one of these labels:

- **[source]** read in the RabbitMQ server source at the named tag.
- **[preliminary]** observed in a throwaway experiment during plan review; not yet reproduced by this project.
- **[measured]** produced by this project's own run, with the version the broker reported.

This plan was written before the project ran. Its **[preliminary]** results have since been reproduced; see `README.md` and `results/` for the measured outcome.

## Background established so far

- **[source]** Every federation plugin uses only the Erlang AMQP 0.9.1 client. The link is opened with `amqp_connection:start` in `deps/rabbitmq_federation_common/src/rabbit_federation_link_util.erl:108` (v4.3.8), and nothing in the federation plugins references AMQP 1.0.
- **[source]** `rabbitmq_federation` is a deprecated no-op plugin that depends on `rabbitmq_exchange_federation` and `rabbitmq_queue_federation` (`deps/rabbitmq_federation/Makefile:2-4`, v4.3.8). This project enables the two real plugins directly.
- **[source]** The 1.0 to 0.9.1 conversion lives in `deps/rabbit/src/mc_amqpl.erl`. Timestamps are truncated to whole seconds (`V div 1000`, lines 808 and 863 at v4.3.8).
- **[source]** The federation link clears `user-id` unless the upstream sets `trust-user-id` (`rabbit_federation_link_util.erl:302`, v4.3.8).
- **[source]** On v4.3.8 a quorum queue consults `x-opt-delivery-time` only in `rabbit_fifo:should_delay/5`, and only with annotations supplied by a `modified` outcome. A plain return passes empty annotations (`rabbit_fifo.erl:323-332`), so the message's own annotation is never consulted.
- **[source]** v4.4.1 adds an enqueue-time hook, `rabbit_quorum_queue:annotate_delivery_time`, which delays first delivery.
- **[source]** For exchange federation, the queue the link creates on the upstream defaults to classic (`rabbit_federation_upstream.erl:156`, v4.3.8). This project keeps that default.
- **[preliminary]** Conversion happens on the upstream node, when its 0.9.1 channel delivers the stored AMQP 1.0 message to the federation link. The downstream side republishes over an in-VM direct connection, which carries the already-converted message. That is why queue type does not affect which fields survive.
- **[preliminary]** Queue type does matter for timing: only quorum queues act on `x-opt-delivery-time`. All test queues are therefore quorum queues (as built: every declared queue; exchange federation's upstream queue is classic).

## Preliminary results to reproduce

These came from the plan review on 4.3.8 and 4.4.1, and were identical on both versions. The project must reproduce them or show why they differ.

| Field | Baseline (no hop) | After either federation hop |
|---|---|---|
| Delivery annotations | dropped | dropped |
| Header durable, priority, ttl | kept | kept |
| Timestamps (`x-opt-delivery-time`, custom annotation, `creation-time`, app property) | ms precision | truncated to whole seconds |
| UUID in annotations or app properties | kept | dropped |
| `user-id` | kept | dropped (default `trust-user-id`) |
| `to`, `subject`, `absolute-expiry-time`, `group-sequence`, `reply-to-group-id` | kept | dropped |
| `correlation-id` ulong | ulong | string |
| Binary app property | binary | string (when valid UTF-8) |
| Footer, data body | kept | dropped |
| Footer, amqp-value body | kept | kept, plus `x-basic-type` annotation |
| Broker-added annotations | `x-exchange`, `x-routing-key` | plus `x-received-from`; queue federation also adds `x-original-exchange`, `x-original-routing-key` |

Delivery time with `x-opt-delivery-time = now + 5s`:

- 4.3.8: no path delayed first delivery. A `modified` outcome carrying the annotation delayed redelivery by about 5 s.
- 4.4.1, exchange federation: the downstream quorum queue delayed the message using the seconds-truncated time, so it arrived early, at about 4.4 s.
- 4.4.1, queue federation: the upstream quorum queue held the message for about 5 s, so the delivery time had already passed when the message reached the downstream queue.

## Layout

```
README.md
PLAN.md
Makefile                 # up, down, run, compare, logs, clean
compose.yaml             # rmq-upstream, rmq-downstream, client
rmq/rabbitmq.conf        # load_definitions, loopback_users = none
rmq/advanced.config      # shorter quorum queue tick, so queue depths are visible
rmq/enabled_plugins      # management, exchange_federation, queue_federation, federation_management
rmq/defs-upstream.json   # vhost, user, permissions, quorum queues, exchange
rmq/defs-downstream.json # vhost, user, permissions, federation-upstream, policies, quorum queues, bindings
client/Dockerfile        # multi-stage golang:1, static binary, ARG GOPROXY
client/go.mod
client/main.go           # github.com/Azure/go-amqp
results/                 # one markdown file per broker version
```

## Compose

- The image is `${RABBITMQ_IMAGE:-rabbitmq:4.3-management}`. `make compare` runs the default and then `rabbitmq:4-management`, writing `results/<reported-version>.md` for each.
- Results are labelled with the version the broker reports, not the image tag.
- Two single nodes with fixed hostnames, `rmq-upstream` and `rmq-downstream`. The default user, plain AMQP, no TLS.
- Only the management UIs publish ports, bound to `127.0.0.1` (15672 upstream, 15673 downstream). The client runs on the compose network.
- Each broker has a healthcheck (`rabbitmq-diagnostics -q check_running`) with a `start_period`. The client depends on `service_healthy`.
- Every CLI call is `docker compose exec -u rabbitmq ...` and runs only after the healthcheck passes. Running the CLI as root before the node has written its Erlang cookie leaves a root-owned cookie, and the node fails to boot.
- Definitions loaded at boot must include the vhost, user and permissions. When definitions are loaded at boot, the broker does not create the default vhost and user.
- `GOPROXY` is a build argument, defaulting to the public Go proxy.

## Topology

| Scenario | Publish (AMQP 1.0) | Consume (AMQP 1.0) |
|---|---|---|
| baseline | upstream `/queues/baseline` | upstream `/queues/baseline` |
| exchange federation | upstream `/exchanges/fed.direct/k` | downstream `/queues/fed.x.q`, bound to the federated `fed.direct` |
| queue federation | upstream `/queues/fed.q` | downstream `/queues/fed.q`, a federated queue |

- Every queue and exchange is declared in the definitions files.
- Queue federation only pulls while the downstream queue has a consumer, so the client attaches its consumer before publishing.

## Client

Publisher:

- Sets every section: header, delivery annotations, message annotations, all 13 properties, application properties, body, footer.
- Header values: durable, priority 7, TTL `10 * time.Minute`. go-amqp's `MessageHeader.TTL` is a `time.Duration`, and go-amqp omits the field entirely when it is zero. It also omits priority when it is 4.
- Message annotations: `x-opt-delivery-time` in the past, sent both as an AMQP timestamp and as a long. Custom `x-opt-*` values of several types.
- Application properties: string, int, long, bool, double, timestamp, binary, UUID.
- `user-id` set to the authenticated user.
- `message-id` and `correlation-id` sent as string, UUID, ulong and binary in separate messages, because each type takes a different conversion path (`mc_amqpl:message_id/3`).
- Each scenario runs twice: once with a data body and once with an amqp-value body. Whether the footer survives depends on the body type.

Consumer:

- Prints one row per field: `preserved`, `changed` (sent and received type and value), or `dropped`.
- Each federated result is compared against the baseline result as well as against what was sent, so that federation's effect is separated from the broker's own.
- Broker-added fields are listed separately.

## Delivery-time scenario

For each path, publish with `x-opt-delivery-time = now + 5s`, once as a timestamp and once as a long:

1. Measure the time from publish to first delivery, and report which node held the message: the upstream or downstream queue depth while the message is waiting.
2. Settle the delivery with a `modified` outcome carrying `x-opt-delivery-time = now + 5s` in its message annotations, then measure the redelivery delay.

A plain `released` outcome does not reach the code that consults the message's annotation on either version, so it is not used.

## Q1 evidence

After the scenarios, run `rabbitmqctl list_connections protocol client_properties` on the upstream. Print the federation link rows: the connection name starts with `Federation link` and the protocol is `{0,9,1}`.

## README contents

- The two questions, and how to run the project, including `make compare`.
- What a federation link is, and why it is AMQP 0.9.1, with source references.
- Where protocol conversion happens. Why queue type does not affect which fields survive, but does decide whether `x-opt-delivery-time` takes effect.
- How 4.3 and 4.4 differ on delivery time.
- Defaults chosen: classic upstream queue for exchange federation, `trust-user-id` false, the default user, no TLS.
- Results tables from real runs, labelled with the version the broker reported.
- A link to this plan.

## Steps

Each step ends with a review before any commit.

1. Compose, configuration and definitions. Bring the stack up on both versions and confirm both federation links are running.
2. The client and the baseline scenario.
3. The exchange and queue federation scenarios.
4. The delivery-time scenario.
5. The README, written from real output.

Before each commit, check the diff for trailing whitespace, secrets, and vendor-specific terminology.

## Decisions

- `trust-user-id`: kept at the default (false) and described in the README.

## As built

Differences between this plan and the finished project:

- The field test sends `x-opt-delivery-time` only as an AMQP timestamp. The long encoding is used only in the delivery-time test.
- Cells read `same`, `changed`, `dropped` or `added`. There is no separate baseline comparison column: the baseline is a column beside the federated ones, and broker-added fields are rows marked `added`.
- The test drops the symbol-typed annotation, because go-amqp decodes symbols as strings.
- Header fields at their default values are omitted from the tables, because go-amqp cannot distinguish them from absent fields.
- Each message carries a nonce application property, checked on receipt and removed before comparison.
- The healthcheck runs the CLI as the `rabbitmq` user.
- The application properties also include a ulong and a 5000-byte string, and the message annotations a valid-UTF-8 binary.
- A variants table replaces the identifier table. It sends small messages for each identifier type, 300-byte strings in the properties and an application property key, a `reply-to` that is not a queue address, and two data sections.
- The "held by" detector reads live queue totals from the management API. It reports "(not observed)" for a fast delivery, and fails the run for an unobserved hold over one second, or for a watched queue that is missing or not empty before publishing. `collect_statistics_interval` is not changed.
- Each run seeds the nonce randomly, so a message left from an earlier run cannot match, and checks the watched queues exist and are empty before publishing a delayed message.
- The variants also cover `urn:uuid:` string ids, percent-encoded `reply-to` values, strings with NUL, a 5000-byte annotation, long and `x-basic-` annotation keys.

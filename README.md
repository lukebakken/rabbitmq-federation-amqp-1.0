# AMQP 1.0 messages through RabbitMQ federation

This project answers two questions about running AMQP 1.0 applications on both sides of a RabbitMQ federation link:

1. Federation links talk AMQP 0.9.1 between brokers. Is there an AMQP 1.0 federation link?
2. If an application publishes with AMQP 1.0 to one broker and a consumer on the federated broker reads with AMQP 1.0, what is lost or changed in the hop? In particular, do the `x-opt-delivery-time` message annotation and the message properties survive?

It runs two single RabbitMQ nodes in Docker Compose, federates an exchange and a queue between them, and uses a Go AMQP 1.0 client to send fully populated messages and report what arrives.

## Short answers

Measured on RabbitMQ 4.3.8 and 4.4.1; the field results are identical on both. Full tables are in [`results/`](results/).

1. **No.** Every federation link is an AMQP 0.9.1 connection. On the upstream node, `rabbitmqctl list_connections` shows each link with protocol `0.9.1` and a connection name starting `Federation link`. Applications can still use AMQP 1.0 on both brokers; only the broker-to-broker hop is 0.9.1.
2. **Several things are lost or changed.** Almost all of it happens in the conversion from AMQP 1.0 to 0.9.1 on the upstream node and back again on the downstream node; the federation link itself also clears `user-id` and adds annotations. See [Where the conversion happens](#where-the-conversion-happens). Every item below is a measured row in `results/`, except where marked; the exact byte limits (255 and 4096) come from the source; the tests send values well below and above them, not at the boundary (see [How it works](#how-it-works)).
   - **`x-opt-delivery-time`** survives, but an AMQP timestamp is truncated to whole seconds. A long is carried unchanged (see the `x-opt-long` row), so a delivery time sent as a long keeps its milliseconds.
   - **Timestamps** in `creation-time`, annotations and application properties are truncated to whole seconds. (A timestamp inside an `amqp-value` body is carried with the body and is not converted; that is from the source, not measured.)
   - **Properties dropped**: `to`, `subject`, `absolute-expiry-time`, `group-sequence` and `reply-to-group-id`; and `user-id`, with the default upstream setting `trust-user-id: false`.
   - **Properties limited to 255 bytes**: a longer `reply-to`, `group-id` or `content-type` is dropped (`content-encoding` takes the same path in the source but is not measured). A string `message-id` or `correlation-id` longer than 255 bytes is moved into a message annotation, `x-message-id` or `x-correlation-id`.
   - **Identifiers**: a ulong `message-id` or `correlation-id` becomes a string; a binary one is moved into `x-message-id` or `x-correlation-id`; a string that is a `urn:uuid:` URN becomes a UUID. A UUID survives.
   - **`reply-to`**: an address that is not `/queues/...` is rewritten into one (`/exchanges/amq.direct/replies` arrives as `/queues/%2Fexchanges%2Famq.direct%2Freplies`); a percent-encoded queue name is re-encoded (`/queues/a%7Eb` arrives as `/queues/a~b`); invalid percent-encoding drops the property.
   - **Values in annotations and application properties**:
     - UUIDs are dropped.
     - A ulong becomes a long, so 2^63 arrives as -2^63. (From the source, any ulong of 2^63 or more overflows: `to_091/2` relabels it as a long, and `rabbit_binary_generator` encodes longs as `<<V:64/signed>>`.)
     - A binary value of up to 4096 bytes that is valid UTF-8 with no NUL becomes a string.
     - A string longer than 4096 bytes, or containing a NUL character, becomes binary.
   - **Keys**: an annotation or application property whose key is longer than 255 bytes is dropped. The annotation `x-basic-custom` is dropped too: the conversion reserves several `x-` names for itself (see below).
   - **Body and footer**: several `data` sections are merged into one. The footer is dropped when the body is a `data` section, and kept when it is an `amqp-value`; in that case the consumer also receives an added `x-basic-type` annotation.
   - **Added by the link**: `x-received-from` on both federated paths, and `x-original-exchange` and `x-original-routing-key` with queue federation.
   - **Delivery annotations** are dropped even without federation, as they are meant for one hop.
   - **Kept, among the values this project tests**: the header (durable, priority, TTL); UUID ids, and string ids under 256 bytes that are not `urn:uuid:` URNs; a `/queues/...` `reply-to` already in the encoding the broker produces; `content-type`, `content-encoding` and `group-id` under 256 bytes; a single `data` section or an `amqp-value` body; and annotation and application property values that are ints, longs, booleans, doubles, non-UTF-8 binary, or strings of at most 4096 bytes without NUL. Values of other shapes or types may be changed; the results tables list exactly what was sent.

The delivery-time behaviour differs between 4.3 and 4.4; see [Delivery time](#delivery-time).

## Running it

Requirements: Docker with Compose v2, `make`, and `jq`.

```sh
make run        # one run against rabbitmq:4.3-management
make compare    # rabbitmq:4.3-management, then rabbitmq:4-management
RABBITMQ_IMAGE=rabbitmq:4.2-management make run   # any other image
```

Each run starts fresh nodes, runs every scenario, writes `results/<reported-version>.md`, and stops the nodes, also when it fails. Set `KEEP_RUNNING=true` to leave them up; if you then use `docker compose` directly, set the same `RABBITMQ_IMAGE`, or Compose recreates the nodes on the default image. The management UIs are on <http://127.0.0.1:15672> (upstream) and <http://127.0.0.1:15673> (downstream), user `guest`, password `guest`.

If the public Go module proxy is unreachable from your network, set `GOPROXY=direct` when running `make`.

## Topology

| Scenario | Publish (AMQP 1.0) | Consume (AMQP 1.0) |
|---|---|---|
| baseline | upstream `/queues/baseline` | upstream `/queues/baseline` |
| exchange federation | upstream `/exchanges/fed.direct/k` | downstream `/queues/fed.x.q`, bound to the federated exchange `fed.direct` |
| queue federation | upstream `/queues/fed.q` | downstream `/queues/fed.q`, a federated queue |

Every queue the definitions declare is a quorum queue; the one exchange federation creates on the upstream is classic (see the defaults below). The baseline shows what the broker does with no federation at all, so any difference between it and a federated column is federation's doing. The delivery-time tests use separate queues (`baseline.dt`, `fed.x.dt`, `fed.dt`) so that their messages never mix with the field tests.

Defaults chosen:

- The queue that exchange federation creates on the upstream node is left at its default type, classic (`rabbit_federation_upstream.erl:156` defaults `queue-type`, and `rabbit_federation_exchange_link.erl:659` passes it as `x-queue-type`).
- The federation upstream keeps `trust-user-id` at its default, `false`.
- Plain AMQP with the default user; no TLS. The only ports published on the host are the two management UIs, bound to `127.0.0.1`.

## How it works

### Why the federation link is AMQP 0.9.1

The federation plugins (`rabbitmq_exchange_federation`, `rabbitmq_queue_federation`, and the shared `rabbitmq_federation_common`) are built on the Erlang AMQP 0.9.1 client. The link connects to the upstream with `amqp_connection:start` (`deps/rabbitmq_federation_common/src/rabbit_federation_link_util.erl:108` at v4.3.8), and nothing in the federation plugins uses AMQP 1.0. The older `rabbitmq_federation` plugin is now a no-op that depends on the other two.

### Where the conversion happens

RabbitMQ stores a message in the protocol it arrived in and converts it when a client of another protocol reads it; for an AMQP 0.9.1 consumer that is `mc:convert(mc_amqpl, ...)` in `rabbit_channel:outgoing_content/2`. An AMQP 1.0 message published to the upstream stays AMQP 1.0 in the upstream queue. The federation link consumes it over AMQP 0.9.1, so the upstream node converts it to 0.9.1 at that point. The link then republishes it to the downstream node over an in-process 0.9.1 connection, which carries the already-converted message. When the AMQP 1.0 consumer reads it on the downstream node, it is converted from 0.9.1 back to 1.0.

The losses come from the first conversion, the `mc_amqp` clause of `mc_amqpl:convert_from/3` (`deps/rabbit/src/mc_amqpl.erl` at v4.3.8), and from the reverse conversion in the same module:

- AMQP 0.9.1 has no slot for `to`, `subject`, `absolute-expiry-time`, `group-sequence` or `reply-to-group-id`, so they are not carried.
- `group-id` is carried in the 0.9.1 `app-id` property and restored from it.
- Message annotations whose keys start with `x-` become 0.9.1 headers, and application properties become headers too.
- Timestamps become 0.9.1 timestamps, which count seconds: `V div 1000` in `to_091/2` for annotations and application properties, and in `unwrap_timestamp/1` for `creation-time`.
- A ulong becomes a signed long (`to_091(Key, {ulong, V})`).
- UUID values have no 0.9.1 type and are discarded (`IS_UNCONVERTIBLE`).
- A `message-id` or `correlation-id` takes its own path (`message_id/3`): a UUID becomes a `urn:uuid:` string, which the reverse conversion turns back into a UUID; a ulong becomes a decimal string; and a binary moves to an `x-message-id` or `x-correlation-id` header, which the reverse conversion turns into a message annotation rather than restoring the property.
- On the way back, a string `message-id` or `correlation-id` that parses as a `urn:uuid:` URN becomes a UUID (`mc_util:urn_string_to_uuid/1`), whether or not it was sent as one.
- A `/queues/...` `reply-to` is URL-decoded on the way in (`cow_uri:urldecode/1`; a decoding error drops it), and any `reply-to` is re-encoded as `/queues/` plus `uri_string:quote/1` of the 0.9.1 value on the way back, which is why other addresses are rewritten.
- String fields carried in 0.9.1 short strings (`reply-to`, `group-id` as `app-id`, `content-type`, `content-encoding`, string ids, and header names) must be under 256 bytes (`IS_SHORTSTR_LEN` in `deps/rabbit/include/mc.hrl`); longer ones are dropped, except ids, which move to a header. Annotations named `x-routing-key`, `x-exchange`, `x-death` or starting with `x-basic-` are not copied into headers (`is_internal_header/1`). `x-basic-type` is instead mapped to the 0.9.1 `type` property and back (4.3.8 also reads `x-basic-delivery-mode`, `x-basic-priority` and `x-basic-expiration` when the header does not set the corresponding field), so whether an `x-basic-` annotation survives depends on its name; this project measures only `x-basic-custom`.
- Binary values become 0.9.1 strings (`to_091(Key, {binary, V})`). On the way back, a 0.9.1 string becomes an AMQP 1.0 string if it passes `mc_util:is_utf8_no_null_limited/1` (valid UTF-8, no NUL bytes, and at most 4096 bytes long) and binary otherwise (`from_091(longstr, V)`). That is why a binary annotation or application property comes back as a string when its bytes happen to pass that check, and a string longer than 4096 bytes comes back as binary.

`user-id` survives the conversion but is then cleared by the federation link itself unless the upstream sets `trust-user-id: true` (`maybe_clear_user_id/2` in `rabbit_federation_link_util.erl` at v4.3.8). This project does not run with that option set.

### Why queue type does not change which fields survive

The conversion happens when the 0.9.1 federation link reads from the upstream, whatever kind of queue the message sits in. The results support this: the exchange federation link reads from the classic queue it creates on the upstream, the queue federation link reads from the quorum queue `fed.q`, and their field results are the same apart from the annotations each link adds and the `x-exchange` and `x-routing-key` values, which follow each path's routing. The two paths also differ in routing, so this is supporting evidence rather than a controlled comparison, and stream queues are not tested.

Queue type does matter for one thing: whether `x-opt-delivery-time` has any effect. Among RabbitMQ's queue types, only quorum queues read that annotation (`rabbit_fifo.erl`, and in 4.4 also `rabbit_quorum_queue.erl` and `rabbit_fifo_v8.erl`). That is why every queue the definitions declare is a quorum queue.

### Delivery time

`x-opt-delivery-time` is the AMQP 1.0 annotation for the earliest time a message may be delivered, in milliseconds since the Unix epoch. The tests publish it as `publish time + 5 s`, once as an AMQP timestamp and once as a long.

Measured:

| | 4.3.8 | 4.4.1 |
|---|---|---|
| First delivery, baseline | immediate | after 5 s, held by the upstream queue |
| First delivery, exchange federation | immediate | timestamp: after 4 to 5 s, varying by run; long: after 5 s. Held by the downstream queue |
| First delivery, queue federation | immediate | after 5 s, held by the upstream queue |
| Redelivery after a `modified` outcome that sets the annotation | after 5 s on every path | after 5 s on every path |

What this shows:

- **4.3** never delays first delivery. A quorum queue in 4.3 only reads `x-opt-delivery-time` from the annotations a consumer attaches to a `modified` outcome when it hands a message back (`rabbit_fifo:should_delay/5`). A plain `released` outcome passes no annotations to that check, so with the queue's delayed-retry setting at its default (disabled) it does not delay.
- **4.4** delays first delivery, because the quorum queue reads the annotation when the message is enqueued (`rabbit_quorum_queue:annotate_delivery_time/1`).
- **With exchange federation**, the message passes straight through the classic queue on the upstream, so the downstream quorum queue applies the delay. By then the timestamp has been truncated to whole seconds, so the message is released up to a second early. Sending the annotation as a long avoids that, because longs keep their milliseconds.
- **With queue federation**, the upstream quorum queue holds the message until the delivery time, because the federation link is just another consumer of that queue. The downstream queue then receives a message whose delivery time has already passed.

The "held by" column in the results comes from the management API, polled every 250 ms while the message is in flight, with `disable_stats=true&enable_queue_totals=true` so that counts are read from the queues rather than from the statistics database. A quorum queue updates those counts on its tick (`queue_coarse_metrics`, read by `rabbit_quorum_queue:quorum_messages/1`), which defaults to 5 s, so the nodes run with `quorum_tick_interval = 500` (`rmq/advanced.config`). The client fails the run if a message is held for over a second without any watched queue reporting it, or if a watched queue does not exist or is not empty before publishing.

## Limitations of the client

- go-amqp decodes AMQP symbols as Go strings, so the client cannot tell a symbol from a string. The conversion maps symbols to 0.9.1 strings (`to_091(Key, {symbol, V})`), so a symbol annotation is expected to come back as a string, but that change is not observable here.
- go-amqp omits a header's priority when it is 4 and its TTL when it is 0, so the tests use priority 7 and a 10-minute TTL.
- go-amqp leaves priority 4, TTL 0, first-acquirer false and delivery-count 0 off the wire, and decodes an absent field as that default, so the client cannot tell a default-valued header field from an absent one. The tables therefore omit header fields at their defaults. `header.first-acquirer` appears as added on every path, including the baseline: the broker sets it on delivery, which is not a federation effect.

## Files

- [`PLAN.md`](PLAN.md): the plan this project was built from, with the evidence behind each claim.
- [`AGENTS.md`](AGENTS.md): guidance for AI agents working on this repository.
- [`TODO.md`](TODO.md): follow-up investigations.
- `compose.yaml`, `rmq/`: the two nodes and their configuration and definitions.
- `client/`: the Go AMQP 1.0 client.
- `run.sh`, `Makefile`: run the scenarios and write `results/`.
- `results/`: one file per broker version, as produced by `run.sh`.

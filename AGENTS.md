# Guidance for AI agents

This repository is a small, public demonstration of what happens to AMQP 1.0 messages that cross a RabbitMQ federation link. Read `README.md` first for what it shows and how; `PLAN.md` records the plan it was built from.

## Hard rules

- **This repository is public.** Write only about open-source RabbitMQ and generic tooling. Do not add names of companies, hosted services, internal tools, hostnames, IP addresses, or anything copied from private conversations. Before every commit, scan the diff for such terms.
- **Every factual claim in prose needs evidence**: a source reference (`file:function` or `file:line` with the RabbitMQ tag) or a measured result in `results/`. Say which it is. Do not describe broker behaviour from memory.
- **Results files are generated.** Never edit `results/*.md` by hand; regenerate them with `make compare` and commit the output. When results change, update the README tables and summaries to match them.
- **Markdown is never hard-wrapped**: one line per paragraph or list item.

## Working on it

- `make compare` is the full test: fresh nodes on `rabbitmq:4.3-management` and `rabbitmq:4-management`, every scenario, one results file each. It takes a few minutes. Set `GOPROXY=direct` if the public Go proxy is unreachable.
- Run RabbitMQ CLI commands only through `docker compose exec -T -u rabbitmq <service> ...`, and only once the service is healthy. The image runs as root with `HOME=/var/lib/rabbitmq`; a CLI call as root can create a root-owned Erlang cookie there. The entrypoint fixes ownership before it starts the server, so the failure needs a root CLI call in the window between that and the server writing its own cookie, but when it happens the node cannot read its cookie and fails to boot. The healthcheck runs through `gosu rabbitmq` for the same reason.
- Definitions are loaded at boot (`load_definitions`), which stops RabbitMQ creating the default vhost and user. The vhost, user and permissions must stay in both `rmq/defs-*.json` files.
- Build and vet the client in a container, for example `docker compose build client`. The Dockerfile runs `go vet`.

## Things that look wrong but are deliberate

- **Every queue the definitions declare is a quorum queue.** (The queue exchange federation creates on the upstream is classic, its default.) Queue type is not expected to change which fields survive, because the conversion happens when the 0.9.1 federation link reads the message; the README gives the evidence and its limits. But only quorum queues act on `x-opt-delivery-time`.
- **`rmq/advanced.config` sets `quorum_tick_interval` to 500 ms.** Quorum queues update the message counts the management API reports on that tick, 5 s by default, and the delivery-time "held by" column needs them sooner. The client queries `/api/queues` with `disable_stats=true&enable_queue_totals=true`, because counts from the statistics database lagged enough that the detector missed some 5 s holds on 4.4.1 during development; with live totals it did not. That observation is not recorded in `results/`.
- **The delivery-time test settles with `modified`, not `released`.** On 4.3 a plain release passes no annotations to the quorum queue's delay check, so with delayed retry at its default (disabled) it cannot show a delay.
- **There is no symbol-typed annotation in the field test.** go-amqp decodes AMQP symbols as Go strings, so the client cannot observe a symbol becoming a string.
- **Header priority is 7 and TTL is 10 minutes.** go-amqp omits priority 4 and TTL 0 from the wire, and `MessageHeader.TTL` is a `time.Duration`, not milliseconds.

## Layout

- `compose.yaml`: `rmq-upstream`, `rmq-downstream`, and the `client` service (Compose profile `client`).
- `rmq/`: shared broker configuration and per-node definitions.
- `client/main.go`: the scenarios, the field-by-field comparison, and the delivery-time measurement.
- `run.sh`: one full run against `$RABBITMQ_IMAGE`; writes `results/<reported-version>.md`.

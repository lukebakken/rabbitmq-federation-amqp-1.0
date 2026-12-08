# TODO

Work queued after the current review, fix and test rounds are finished, in this order.

1. **Investigate why the conversion behaves as measured.** For each loss or change the README lists, find the reason in RabbitMQ's source and history (`git log`, `git blame`, linked issues and pull requests) rather than only the code that does it. Cover at least: timestamps truncated to seconds, the properties with no AMQP 0.9.1 slot, UUIDs discarded, ulong becoming long (the source has a `TODO: we could try to constrain this` at `to_091(Key, {ulong, V})` in `mc_amqpl.erl`), binary ids not restored, the footer surviving only with an `amqp-value` body, the federation link clearing `user-id`, and why 4.3 quorum queues only read `x-opt-delivery-time` from a `modified` outcome while 4.4 also reads it at enqueue. Record which behaviours are deliberate and which look accidental.
2. **Assess the feasibility of an AMQP 1.0 federation link.** What it would take for exchange and queue federation links to use AMQP 1.0 between brokers, which of the measured losses that would remove, and what existing AMQP 1.0 code in RabbitMQ (for example the AMQP 1.0 Erlang client used by Shovel) could be reused.

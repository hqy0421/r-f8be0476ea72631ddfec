# Architecture and state transitions

## Identity layers

A display key such as `default/catalog` selects competing exports; it is not an identity. The local service identity is `(cluster_id, service_uid)`. Each mutation produces a higher export epoch, while each endpoint carries its own instance generation. This separation allows an operator to withdraw and recreate a display name without a delayed message reviving the old service or an old health lease certifying a new process.

## Delivery boundary

The producer writes the same serialized export record into one outbox per peer. Sequences are allocated independently because one consumer can be partitioned while another remains current. The consumer first persists an inbox row. Its contiguous acknowledgement stays unchanged until the row has updated the remote export view, created a decision revision, replaced the import and endpoint references, written a receipt and changed the inbox status within one SQLite transaction.

This order makes a receive-only success safe to retry. A producer that loses the HTTP response sends the same sequence and digest again. A different digest for an existing sequence is corruption and stops the stream. A sequence gap also stops the source, preventing an old contract from arriving after and overwriting a newer contract.

## Multi-source decisions

Peer priority and cluster ID give a deterministic first source. Other sources join only when their canonical port contract matches. Compatible endpoints with the same UID, address and instance generation are coalesced, while their source references remain separate. An incompatible reuse of an endpoint UID is rejected for that source. Every decision is stored as an immutable revision before the import head moves.

## Projection and cleanup

The import is a read model for a namespace/name key. `endpoint_sources` records which source service and export epoch keep each endpoint alive. A withdrawal updates the source record and recalculates the entire key. Deleting one source therefore preserves an endpoint used by another source, and deleting the final source removes the import. The receipt is part of the same transaction, so a visible withdrawal receipt always corresponds to the projected result.

## Safe inbox compaction

A long-lived partition can leave a consumer with a million-row inbox while only the unprojected tail is still needed. `CompactInbox` removes terminal (`applied`/`rejected`) rows but never changes the delivery semantics they backed.

The compaction boundary is the contiguous acknowledged watermark minus a `retain` margin. Only rows at or below that boundary can be removed, and an explicit guard refuses to cross any `received` row inside the window, so an early unprojected record can never be deleted over. Each removed row leaves a slim evidence row in `inbox_archive` carrying its `record_id`, digest, terminal status and timestamps — the payload itself is dropped. An immutable `inbox_compactions` record stores the window, the watermark before and after, the row count and a tree digest over the archived rows; a table-level `CHECK(ack_after = ack_before)` makes a moving watermark impossible even if application code is bypassed.

The whole operation is one transaction and, before commit, re-verifies that the archive plus the remaining inbox cover sequences `1..ack` as one gap-free prefix and that the number of deleted rows equals the number archived. Gap detection therefore survives a restart with an empty inbox: the watermark still defines the next expected sequence. Duplicate redelivery of a compacted sequence is accepted only when its digest matches the archived evidence; a changed digest or a sequence with no evidence anywhere is rejected as a digest/integrity failure. The auditor re-derives every run's window, row count and tree digest and reports any gap, overlap or duplicate across the two evidence stores. Imports, decisions, receipts and probes live outside the inbox and are never touched, so the projected result and its acknowledgement semantics are identical before and after compaction.


## Probes

An HTTP probe is keyed by source cluster, service UID, export epoch, endpoint UID, endpoint instance generation and port name. The tuple is intentionally more specific than an address. A new contract, source or process gets no health status until it is checked. The `/healthz` request goes to the selected target port and stores its bounded lease; consumers expose the result beside the imported endpoint.

## Migration

Schema version 1 recorded fixed imported rows without delivery logs, export epochs or source reference tables. Its executable writer is `cmd/legacy-fixture`. The upgrade groups the original rows by source service, creates epoch 1 source exports, reconciles each display key, projects endpoint ownership and records one receipt per source. Schema version 2 gains generation-bound probe leases in version 3. Version 4 adds the `inbox_archive` and `inbox_compactions` tables that retain digest evidence and an immutable run trail when terminal inbox rows are compacted; earlier databases gain both tables empty and keep their existing watermarks. The database cluster identity is retained throughout and prevents accidental attachment to another cluster process.

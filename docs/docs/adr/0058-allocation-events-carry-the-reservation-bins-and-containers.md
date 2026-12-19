---
id: 0058-allocation-events-carry-the-reservation-bins-and-containers
slug: /adr/0058-allocation-events-carry-the-reservation-bins-and-containers
title: "0058. OrderAllocated/OrderPartiallyAllocated lines carry the reservation's bins and containers"
sidebar_label: "58. Allocation events carry bins and containers"
sidebar_position: 58
description: "ADR 0058 — additively extends the integration payload of OrderAllocated and OrderPartiallyAllocated: each lines[] entry gains an optional allocations[{bin_id, container_id?, quantity}], decoded from inventory-storage's Reservation response and stored on the order line. Opt-in: ALLOCATION_DETAIL_MODE=off (default) keeps today's bytes and rows."
---

# 0058. OrderAllocated/OrderPartiallyAllocated lines carry the reservation's bins and containers

## Status

Accepted — implemented by the change that introduces this record. Additive on a
v1 payload, like ADR [0008](./0008-fulfillment-class-demand-shape-classifier.md) (`fulfillment_class`),
[0017](./0017-per-shipment-group-promising.md) (per-line promise) and [0050](./0050-allocation-events-carry-the-orders-fulfillment-site.md)
(`site_id`): field names, shapes and the `dataschema` stay as they are. Implemented on `develop` (status updated 2026-12-18 from Proposed; see commit b6b651c).

## Context

inventory-storage's `POST /reservations` answers with `allocations[]`: the stock
units the reservation drew from, each with the `binId` the picker goes to and,
since its ADR 0054, the `containerId` (tote licence plate) whose transport the
WES requests. This context decoded only `id` (`reservationResponse`), and
`Order.Allocate(lineNo, reservationID)` kept the id and nothing else, so the bin
and the container were dropped at the first hop. `OrderAllocated` therefore
carries neither, wes-work-planning plans the pick from its local slot-plan face
(its ADR 0048, "phase 2: propagate the reserved bin"), and a container id can
never reach a work unit (network WCS campaign, W0.3a).

## Decision

1. **Decode the allocations.** `ports.ReservationResult` gains
   `Allocations []shared.LineAllocation{BinID, ContainerID, Quantity}`; the
   inventory-storage client fills it from `allocations[].binId/containerId/quantity`
   (optional; absent = empty). The stock unit id is not kept.
2. **Store them on the line.** `Order.RecordAllocations(lineNo, allocations)`
   (Allocated lines only) keeps a copy on `OrderLine`; a re-reservation before
   release (`reconfirmAllocatedLines`) replaces them, `LoseReservation` clears
   them. Migration `0017_line_allocations` adds `order_lines.allocations JSONB NULL`
   (`[{"bin_id","container_id"?,"quantity"}]`, NULL when none).
3. **Carry them on the event.** `ReleasedLine` (`lines[]` of both events) gains
   the optional `allocations[{bin_id, container_id?, quantity}]`, omitted when
   empty (`omitempty`). `additionalProperties: false` stays on the object; the new
   member is declared in `apis/asyncapi.yaml`. One entry per allocation, in the
   order inventory-storage returned them; this context does not pick, merge or
   split. A line allocated across several totes carries several entries; what to
   do with that is the consumer's decision (wes-work-planning: single-allocation
   lines only in v1).
4. **Opt-in: `ALLOCATION_DETAIL_MODE`.** `off` (default, also when unset) keeps
   today's behaviour byte for byte: the allocations are not stored, the events
   carry no `allocations`, and the column stays NULL. `on` stores and publishes
   them. Any other value refuses to boot. Legacy-unchanged is pinned by the
   golden `data` bytes (`emptySiteAllocatedData`, re-asserted with an empty
   `Allocations`) and by a use-case test with the mode off.
5. **Not on the analytics topic.** The analytics twin needs no bin; its payload
   is untouched.

## Consequences

- A consumer that ignores unknown members (wes-work-planning's decoder today) is
  unaffected; the pinned copies of `apis/asyncapi.yaml` in the consumers go stale
  by the new optional member and need a refresh PR each (list in the campaign
  report).
- Enabling the mode before wes-work-planning's `PICK_SOURCE_MODE=allocation`
  ships only adds bytes to the event; nothing changes on the floor.
- Orders allocated before the mode was turned on carry no allocations (the
  column is NULL); they are not backfilled. A reconfirm at release time fills
  them in when the mode is on.
- Reservation state stays owned by inventory-storage: this context stores a
  relay of where the stock sat at allocation time, not an authoritative view.

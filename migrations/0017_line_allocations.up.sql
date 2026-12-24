-- ADR 0058: the bins and containers a line's reservation drew from, kept so
-- OrderAllocated can carry them (ALLOCATION_DETAIL_MODE=on). Additive and
-- nullable: with the mode off nothing writes it and every row reads as before.
-- Shape: [{"bin_id": "AS-01", "container_id": "TOTE-000123", "quantity": 2}].
ALTER TABLE order_lines
    ADD COLUMN allocations JSONB NULL;

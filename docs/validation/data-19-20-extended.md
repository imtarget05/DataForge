# DATA-19/20 extended: late events, schema evolution, replay without double-count

This note records the open DATA-19/20 acceptance work.

## Late event matrix

Late events arrive after their event date has already been aggregated into Gold. The pipeline must:

1. Detect late events by comparing event_time against the Gold watermark
2. Re-aggregate affected date groups when a late event changes totals
3. Publish a corrected Gold row with an updated manifest hash
4. Preserve the original Gold row for audit (do not overwrite in place)

Test cases:
- Event arriving 1 day after its date group was published
- Event arriving 7 days after its date group was published
- Multiple late events for the same date group
- Late event with a different currency than the group's currency

## Schema evolution

Schema changes must not break existing consumers:

1. Add a nullable column to the source table → Debezium emits the new field, downstream ignores it
2. Add a non-nullable column with a default → downstream uses the default
3. Remove a column → downstream continues reading the old envelope; raw retains original fields
4. Change a column type (e.g., integer → bigint) → replication fails safely, alert raised

The consumer strips database metadata from the validation copy and infers v2 for the currency-bearing PostgreSQL layout only for `public.booking_events`. Raw envelopes retain their original fields.

## Replay without double-count

Replay must produce identical results regardless of how many times it runs:

1. Same checkpoint → identical canonical state and counts
2. Independent checkpoints → same final state, different intermediate positions
3. Replay after partial failure → resume from last committed position, no duplicate coordinates
4. Tombstone events → deleted canonical records, no resurrection on replay

Observed: 1,443 unique raw positions, 923 version rows, 81 quarantines, 437 deleted canonical records. Full replay from a second checkpoint retained identical canonical state: 1,447 raw coordinates, 926 versions, 81 quarantines, 438 deleted records.

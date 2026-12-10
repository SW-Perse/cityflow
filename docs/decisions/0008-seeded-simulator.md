# ADR 0008: Seeded simulator core and Kafka shell

## Context

J2 needs repeatable parking events and fault injection that can be tested without Docker or Kafka. The event contract is frozen, and the same simulator must support a live Kafka run and a quick deterministic backfill.

## Decision

Keep the generator and fault transformations pure: use `random.Random(seed)`, a timezone-aware simulated clock, the checked-in reference CSVs, and YAML-configured daily occupancy curves. Keep timing, Kafka delivery callbacks, and the `simulator-control` consumer in the producer/CLI shell. Use PyYAML's safe loader because the requested config is YAML; the Python standard library has no YAML parser.

## Consequences

Unit tests can verify event validity, occupancy bounds, sequencing, and silence behavior without infrastructure. Kafka remains an optional runtime dependency of the shell rather than the generator. `speedup` changes wall-clock pacing but not the generated event stream.

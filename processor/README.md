# Processor

Reserved for the J3 Python consumer. It will validate contract v1, apply PostgreSQL dedup and state transactions, insert valid events into ClickHouse, and publish rejected events to the DLQ.

The processor is intentionally not implemented in J2.

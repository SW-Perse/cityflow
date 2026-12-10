# Processor

Reserved for the J4 Python consumer. It will read Kafka in small batches, validate contract v1, apply PostgreSQL dedup and state in one transaction per batch, write accepted events to ClickHouse in one batch insert, commit the offsets last, and publish rejected events to the DLQ.

The processor is not implemented yet.

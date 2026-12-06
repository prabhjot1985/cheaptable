# Chaos tests

Fault injection suite (spec §13 M3): `SIGKILL` Primary mid-write, AZ network partitions,
slow NVMe, stale-epoch zombie Primary attempting S3 MANIFEST writes, proxy failover.

Exit criteria: `RPO = 0` across 100+ randomized runs, `RTO < 5s` under load.

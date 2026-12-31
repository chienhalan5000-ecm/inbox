# What the cleanup of processed_event costs (ECM-65)

`bench/run.sh` runs `TestBenchCleanup` of `bench_test.go`: a real Kafka and PostgreSQL in the test containers, a real consumer with the role of the
service, 200 events per second in 5 partitions, `processed_event` with 1M rows. In a round "cleanup" all rows are older than 30 days and the consumer
deletes them; in a round "idle" they are 10 days old and stay. 10 rounds of each, alternating, after one of each that does not count. The time of
an event is from the moment it is given to Kafka until its transaction is committed.

## 2027-01-01

Files: `out/2027-01-01-ecm65-quiet-*.bench`, and `out/2027-01-01-ecm65-*.bench` of the run before. `compare.sh idle cleanup` for the quiet run:

    p50   1.082m ± 2%    1.312m ± 1%   +21.25% (p=0.002 n=10)
    p95   1.727m ± 12%   2.193m ± 4%   +26.96% (p=0.002 n=10)
    p99   3.243m ± 21%   4.220m ± 38%  +30.13% (p=0.015 n=10)
    max   16.87m ± 83%   13.25m ± 59%  ~ (p=0.631 n=10)
    Cleanup/1M_rows      6.153 s ± 1%

- **An event takes 20 to 30% longer while old rows are deleted**, that is less than 1 ms: 95% of them end within about 2 ms in both cases.
- **1M old rows are gone in about 6 seconds**, 200 calls one after the other. In normal use an hour brings far fewer.
- **A row takes 106 bytes, indexes included**: per 1M rows 52 MB table, 32 MB primary key, 22 MB index on `processed_at`. The ids are UUIDv7 in order;
  random ids need more. 1M events per day for 30 days are about 3 GB.
- **The space is used again.** Measured by hand, `out/2027-01-01-ecm65-space.txt`: 1M rows deleted, `VACUUM`, 1M new rows. The table kept its size; the primary key grew from 32 to
  63 MB, because PostgreSQL frees pages of an index one `VACUUM` later.

**Not explained:** in the first run 2 of 10 rounds "cleanup" had a time in which events waited 1 to 2 seconds, and the cleanup took 9 to 11 seconds instead
of 6. Both times other commands were running on the same PC (containers being started, a large log being read), and in the quiet run it did not happen in
10 rounds. A round "idle" also had a slower one in each run, up to 0.1 seconds. A run with autovacuum every second, which worked on the table during
the cleanup, showed no such time (one round, its files were not kept). So a slow disk is likely and the cleanup makes it worse, but that is not proven.

Not measured: the NestJS consumer, which calls the same function, and a table of 30M rows.

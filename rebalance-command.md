# Rebalance

`rebalance` is used for:
- targeted broker storage rebalancing*
- incremental scaling

*In contrast to storage rebalancing in `rebuild` (which requires that 100% of partitions for a targeted topic are relocated), `rebalance` is used for partial partition rebalancing from most to least storage utilized brokers.

Rebalance takes an input topic list (similarly to [rebuild](https://github.com/DataDog/kafka-kit/wiki/rebuild-command#--topics): comma delimited with regex support) and a broker list. Typically the broker list would include all brokers that the target topics(s) currently occupy. Removing brokers is not allowed in rebalance; only adding additional, new brokers is permitted.

Rebalance uses [the same](https://github.com/DataDog/kafka-kit/wiki/rebuild-command#storage) broker/topic metrics mechanism as rebuild (both of which can be supplemented with [metricsfetcher](https://github.com/DataDog/kafka-kit/tree/master/cmd/metricsfetcher)). Rebalance works by examining the free storage utilization on all referenced brokers and selecting those that are more than 20% below the harmonic mean (configurable via the `--storage-threshold` parameter). For each broker targeted for partition offloading, partitions are planned for relocation to the least-utilized destination. Relocations can be scoped by `rack.id` via the `--locality-scoped` flag. For instance, if `rack.id` values reflected physical data centers, performing a rebalance with a locality scope would rebalance partitions among brokers per each data center in isolation.

Destination broker suitability is determined as either:

- (locality scoped) the least utilized broker with the same `rack.id` as the offload target
- (non locality scoped) the least utilized broker that wouldn't result in duplicate `rack.id` values in the resulting ISR
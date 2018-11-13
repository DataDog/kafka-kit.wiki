# Rebalance

`rebalance` is used for:
- targeted broker storage rebalancing*
- incremental scaling

*In contrast to storage rebalancing in `rebuild` (which requires that 100% of partitions for a targeted topic are relocated), `rebalance` is used for partial partition rebalancing from most to least storage utilized brokers.

Rebalance takes an input topic list (similarly to [rebuild](https://github.com/DataDog/kafka-kit/wiki/rebuild-command#--topics): comma delimited with regex support) and broker list.
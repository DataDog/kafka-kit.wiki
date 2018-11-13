Topicmappr has two primary commands: `rebuild` and `rebalance`.

```
$ topicmappr -h
Usage:
  topicmappr [command]

Available Commands:
  help        Help about any command
  rebalance   [BETA] Rebalance partition allotments among a set of topics and brokers
  rebuild     Rebuild a partition map for one or more topics

Flags:
  -h, --help               help for topicmappr
      --zk-addr string     ZooKeeper connect string (for broker metadata or rebuild-topic lookups) (default "localhost:2181")
      --zk-prefix string   ZooKeeper namespace prefix (for Kafka brokers)

Use "topicmappr [command] --help" for more information about a command.
```

# Rebuild

[Docs](https://github.com/DataDog/kafka-kit/wiki/Rebuild-command)

`rebuild` is used for:
- replacing brokers
- removing brokers (scaling down or preparing a broker to be decommissioned)
- adding brokers (scaling up or replacing one broker with two or more brokers)
- isolating one or more topics to a specific set of brokers
- building optimized shard placements from scratch (by partition count or by storage bin-packing)
- changing replication factors

# Rebalance

[Docs](https://github.com/DataDog/kafka-kit/wiki/Rebalance-command)

`rebalance` is used for:
- targeted broker storage rebalancing*
- incremental scaling

*In contrast to storage rebalancing in `rebuild` (which requires that 100% of partitions for a targeted topic are relocated), `rebalance` is used for partial partition rebalancing from most to least storage utilized brokers.
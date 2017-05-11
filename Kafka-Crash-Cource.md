Kafka is a messaging system, where messages are belong to `partitions` within `topics`, and are stored by `brokers`.

## Glossary

- **Broker**: a Kafka server node.
- **Leader**: a selected `broker`, which receives produced `messages` and returns fetched `messages` for a `partition` of a `topic`.
- **Client**: a Kafka client which communicates with brokers.
- **Message**: a unit of messaging, belonging to a particular `partition` within a `topic`. Messages are stored by `brokers`.
- **Topic**: a named collection of `messages`, allocated across a number of `partitions`.
- **Offset**: a numeric position of a `message` within a `partition` of a `topic`.
- **Partition**: a sequence of `messages` ordered by `offset`.
- **Consumer Group**: a group of `client` instances consuming a `topic` as coordinated by a `group coordinator`.
- **Group Coordinator**: a `broker` designated as the coordinator for a `consumer group`.
- **Retention Policy**: a policy configurable by `topic` which defines the maximum age of `messages` within a `topic`, and the maximum size of a `partition` within a `topic`. `Messages` beyond the threshold are removed.
- **Producer**: a `client` which writes `messages` to partitions of a topic by communicating with the leading broker for that topic/partition combination.
- **Consumer**: a `client` which fetches `messages` from `partitions` of a `topic`.

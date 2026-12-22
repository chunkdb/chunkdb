# Slot member statements

`WATCH table SLOT 'name' MEMBER 'worker' ACK TIMEOUT ms` joins a slot with two or more partitions. The reply names the assigned partitions and the token to quote in `ACK revision GENERATION 'token'`. After a `rebalance` push, issue WATCH again with the same member name and timeout. See [Member groups](../reference/feed/member-groups.md#member-groups).

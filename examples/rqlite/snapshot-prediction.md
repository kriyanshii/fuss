On a normal filesystem I expect incremental snapshots before the fault,
an election after loss of the leader, and linearizable operations after
restart or partition healing. A safety verdict would contradict the
consistency prediction. Missing snapshot records or fault hits leave the
intended exercise unverified.

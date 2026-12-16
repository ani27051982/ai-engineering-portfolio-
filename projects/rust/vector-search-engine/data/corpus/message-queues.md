# Message queues

Message queues deliver messages between services. A message can be up to 256 KB and is kept for 4 days by default, configurable up to 14 days.

## Delivery

A received message stays invisible to other consumers for a visibility timeout of 30 seconds by default. If the consumer does not delete it in time, the message becomes visible again.

## Dead letter queues

After a configurable number of receives, 5 by default, a message moves to the dead letter queue so it stops blocking the queue.

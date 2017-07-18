This page describes events logged by Kafunk, organized by the source module.

## Kafunk.Chan

This module is responsible for the TCP channel to individual Kafka brokers.

| Module      | Event                     | Description
| ------------|---------------------------|------------|
| Kafunk.Chan | tcp_connecting            | A TCP connection is being established. |
| Kafunk.Chan | tcp_connected             | A TCP connection has been established. |
| Kafunk.Chan | tcp_connection_timed_out  | The TCP connection attempt timed out. |
| Kafunk.Chan | tcp_connection_failed     | The TCP connection attempt failed. |
| Kafunk.Chan | recovering_tcp_connection | Re-establishing a TCP connection after a clean close or a failure. |
| Kafunk.Chan | received_empty_buffer | An empty TCP packet was sent by the remote endpoint, indicating a socket close. Depending on retry policy, will be followed by `recovering_tcp_connection`. |
| Kafunk.Chan | receive_failure | An exception during an attempt to receive from a TCP connection. | 
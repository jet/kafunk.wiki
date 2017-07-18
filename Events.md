This page describes events logged by Kafunk, organized by the source module.

## Resource

This module is responsible for providing fault-tolerance for operations on resources, such as sockets, cluster views, etc.

| Module      | Event                       | Description
| ------------|-----------------------------|------------|
| Resource | `recovery_failed` | The attempt to recover a resource has failed. |

## Kafunk.TcpSession

This module is responsible for creating a request-reply session atop TCP. 

Dependencies: `Resource`

| Module      | Event                       | Description
| ------------|-----------------------------|------------|
| Kafunk.TcpSession | `received_response_was_already_cancelled` | A response was received to a request that was already cancelled due to time out. |
| Kafunk.TcpSession | `response_decode_exception` | An attempt to decode a TCP frame raised an exception. |
| Kafunk.TcpSession | `clash_of_the_sessions` | A correlation id of a response did not match a pending request. |
| Kafunk.TcpSession | `restarting_receive_loop` | The TCP receive loop is being restarted after the connection has been re-established. |
| Kafunk.TcpSession | `receive_loop_faiure` | An exception was raised in attempting to receive from a TCP connection` |


## Kafunk.Chan

This module is responsible for the TCP channel to individual Kafka brokers.

Dependencies: `Resource`, `Kafunk.TcpSession`

| Module      | Event                       | Description
| ------------|-----------------------------|------------|
| Kafunk.Chan | `tcp_connecting`            | A TCP connection is being established. |
| Kafunk.Chan | `tcp_connected`             | A TCP connection has been established. |
| Kafunk.Chan | `tcp_connection_timed_out`  | The TCP connection attempt timed out. |
| Kafunk.Chan | `tcp_connection_failed`     | The TCP connection attempt failed. |
| Kafunk.Chan | `recovering_tcp_connection` | Re-establishing a TCP connection after a clean close or a failure. |
| Kafunk.Chan | `received_empty_buffer` | An empty TCP packet was sent by the remote endpoint, indicating a socket close. Depending on retry policy, will be followed by `recovering_tcp_connection`. |
| Kafunk.Chan | `receive_failure` | An exception during an attempt to receive from a TCP connection. |
| Kafunk.Chan | `request_timed_out` | A TCP request-reply operation timed out. |
| Kafunk.Chan | `request_exception` | A TCP request-reply operation raised an exception. |

## Kafunk.Conn

This module is responsible for managing TCP channels for a cluster of Kafka brokers.

Dependencies: `Resource`, `Kafunk.Chan`

| Module      | Event                       | Description
| ------------|-----------------------------|------------|
| Kafunk.Conn | `discovered_dns`            | DNS entries for a host name have been resolved. |
| Kafunk.Conn | `removing_broker` | A broker channel is being removed. |
| Kafunk.Conn | `connecting_to_bootstrap_brokers` | Establishing connection to the brokers specified in the bootstrap list. |
| Kafunk.Conn | `received_cluster_metadata` | Received a metadata response. |
| Kafunk.Conn | `leaderless_partition_detected` | A partition without a leader was found in cluster metadata. |
| Kafunk.Conn | `refreshing_metadata` | Refreshing cluster metadata. |
| Kafunk.Conn | `received_group_coordinator` | Received group coordinator response. |
| Kafunk.Conn | `broker_request_failed` | A request on a broker channel failed. |
| Kafunk.Conn | `broker_chan_connection_failed` | A connection attempt to a broker has failed. |
| Kafunk.Conn | `channel_response_errored` | A response from a broker channel has a Kafka error code. |
| Kafunk.Conn | `broker_chan_retry_limit_reached` | The retry policy for operations on a broker channel has been exceeded. |
| Kafunk.Conn | `missing_route` | A channel to a broker was not yet established. Will be established as a result. |
| Kafunk.Conn | `recovering_broker_chan_error` | Recovering from a broker channel operation error. |
| Kafunk.Conn | `closing_connection` | Closing the connection. |


 



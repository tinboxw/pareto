# Broker

- `broker/transport` provides NATS and MQTT clients.
- `broker/natsserver` starts an authenticated NATS server on loopback. Pass a startup context to `Start` and call `Close` at process shutdown.

## NATS request/reply

Use `NATS.Request` with a deadline. Incoming requests carry a local `Message.Respond` callback. NATS RPC requires a server that supports headers. `ipc.Respond` sends a classified failure in `Pareto-Rpc-Error` as `code/reason/stage`. `RPC.Call` and `ipc.RequestNATS` decode this header before business data. Use `errors.As` with `*ipc.RPCError` to distinguish `delivery_failed` from `outcome_unknown`. An ordinary application response, including an empty response, has no error header. RPC connections disable reconnect buffering.

## MQTT 5.0

The MQTT client uses Paho Go. Publishing resumes only after all subscriptions are acknowledged on reconnect. Overlapping filters are rejected. Events are handled in arrival order. Requests run concurrently with a separate path for replies.

## Registry URL options

Registry Bus and RPC connections and direct NATS connections through `broker/transport` accept these optional URL parameters.

| Option | Meaning |
| --- | --- |
| `timeout` | Connection attempt timeout. Agent also uses it as the embedded NATS startup deadline. |
| `reconnect_wait` | Wait between reconnect attempts. |
| `max_reconnects` | Reconnect attempt limit. `0` disables retries and `-1` allows unlimited retries, the Pareto default. |
| `ping_interval` | Interval between client pings. |
| `max_pings_out` | Maximum outstanding client pings, expressed as a positive integer. |

Use positive Go durations such as `5s` or `750ms` for the duration options.

```json
{
  "service": {
    "registry": "nats://REGISTRY_TOKEN@127.0.0.1:4222?timeout=5s&reconnect_wait=1s&max_reconnects=10"
  }
}
```

In a server list, each configured option applies to the connection. When it appears on more than one URL, the values must agree. Other URL parameters are passed through.

Omitting `timeout` keeps the NATS client connection default. Agent allows 15 seconds for embedded startup when the parameter is omitted.

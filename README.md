# amalgame-messaging-mqtt

MQTT 3.1.1 client for [Amalgame](https://github.com/amalgame-lang/Amalgame).
Pure-protocol implementation over raw TCP — no vendored client lib, no
`-lmosquitto` / `-lpaho` at link time. Works against any MQTT 3.1.1
broker: Mosquitto, HiveMQ, EMQX, AWS IoT, Azure IoT Hub.

## Install

```bash
amc add github.com/amalgame-lang/amalgame-messaging-mqtt@v0.1.0
```

Requires **amc 0.5.0+**.

## Surface

```amalgame
import Amalgame.Messaging.MQTT

let m = MQTT.Open("127.0.0.1", 1883, "my-client-id")
if (!MQTT.IsOpen(m)) {
    Console.WriteLine("connect failed: " + MQTT.LastError(m))
    return
}

MQTT.Subscribe(m, "sensors/temp")
MQTT.Publish(m, "sensors/temp", "23.4")

if (MQTT.WaitMessage(m, 5000)) {
    Console.WriteLine(MQTT.LastTopic(m) + " = " + MQTT.LastPayload(m))
}

MQTT.Close(m)
```

### v0.1.0 method surface

| Method | Returns | Notes |
|---|---|---|
| `MQTT.Open(host, port, clientId)` | `AmalgameMQTT*` | CONNECT + clean-session + 60s keepalive |
| `MQTT.Close(m)` | `void` | Sends DISCONNECT then closes socket |
| `MQTT.IsOpen(m)` | `bool` | Connection alive? |
| `MQTT.LastError(m)` | `string` | Empty on success |
| `MQTT.Ping(m)` | `bool` | PINGREQ → PINGRESP |
| `MQTT.Publish(m, topic, payload)` | `bool` | QoS 0, fire-and-forget |
| `MQTT.Subscribe(m, topic)` | `bool` | QoS 0; awaits SUBACK |
| `MQTT.WaitMessage(m, timeout_ms)` | `bool` | Blocks until PUBLISH or timeout |
| `MQTT.LastTopic(m)` | `string` | Topic of last received message |
| `MQTT.LastPayload(m)` | `string` | Payload of last received message |

## Deferred to v2

QoS 1 (PUBACK), QoS 2 (full 4-way handshake), retain, last-will,
automatic keepalive timer, multi-topic SUBSCRIBE in one packet,
MQTT 5 properties, TLS, username/password auth.

## Threading

`AmalgameMQTT*` is single-owner. Don't call WaitMessage from one
thread while Publish runs on another against the same handle —
the wire is half-duplex per packet. Different handles are safe.

## Tests

```bash
./tests/run_tests.sh /path/to/amc
```

The runner probes `127.0.0.1:1883` for a running broker; if none
is reachable every test SKIPs cleanly. Start a broker locally
with `docker run --rm -p 1883:1883 eclipse-mosquitto:2 mosquitto
-c /mosquitto-no-auth.conf` or `sudo apt install mosquitto &&
mosquitto &`.

## Licence

Apache-2.0. See [`LICENSE`](LICENSE) and [`NOTICE.md`](NOTICE.md).

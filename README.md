# amalgame-messaging-mqtt

MQTT 3.1.1 client for [Amalgame](https://github.com/amalgame-lang/Amalgame).
Pure-protocol implementation over raw TCP — no vendored client lib, no
`-lmosquitto` / `-lpaho` at link time. Works against any MQTT 3.1.1
broker: Mosquitto, HiveMQ, EMQX, AWS IoT, Azure IoT Hub.

## Install

```bash
amc add github.com/amalgame-lang/amalgame-messaging-mqtt@v0.3.0
```

Requires **amc 0.8.58+** and OpenSSL (`libssl-dev`), linked for TLS since v0.3.0.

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

### v0.1.0 method surface (unchanged)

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

### v0.3.0 : options, binary, QoS 1, retain, TLS

```amalgame
let o = MQTT.Options()
MQTT.OptUser(o, "kairos", password)                // password from the environment, never in code
MQTT.OptWill(o, "plant/state/me", offlineBytes, 1, true)   // binary last will, QoS 1, retained
MQTT.OptKeepAlive(o, 10)
MQTT.OptTls(o, "ca.pem", "client.pem", "client.key")       // "" : system store / no client certificate
let m = MQTT.Connect("broker.local", 8883, "my-client-id", o)

MQTT.SubscribeQos(m, "plant/#", 1)
MQTT.PublishBytes(m, "plant/cmd", bytes, 1, false)         // returns once the broker acknowledged
if (MQTT.WaitMessage(m, 1000)) {
    let b: List<int> = MQTT.LastPayloadBytes(m)            // binary-safe (NUL bytes kept)
    let kept: bool = MQTT.LastRetain(m)
}
```

| Method | Returns | Notes |
|---|---|---|
| `MQTT.Options()` | `AmalgameMQTTOpts*` | keep alive 60 s, clean session, 10 s timeout |
| `MQTT.OptUser(o, user, password)` | `void` | |
| `MQTT.OptWill(o, topic, List<int>, qos, retain)` / `OptWillText` | `void` | published by the broker if the client vanishes |
| `MQTT.OptKeepAlive(o, seconds)` / `OptClean(o, bool)` / `OptTimeout(o, ms)` | `void` | timeout : TCP connect, CONNACK, PUBACK, SUBACK |
| `MQTT.OptTls(o, caFile, certFile, keyFile)` | `void` | TLS 1.2+, the broker name or IP always checked |
| `MQTT.Connect(host, port, clientId, o)` | `AmalgameMQTT*` | `IsOpen` / `LastError` (refusal reason in clear) |
| `MQTT.PublishWith(m, topic, text, qos, retain)` | `bool` | QoS 0 or 1 |
| `MQTT.PublishBytes(m, topic, List<int>, qos, retain)` | `bool` | binary-safe |
| `MQTT.SubscribeQos(m, topic, qos)` | `bool` | |
| `MQTT.LastPayloadBytes(m)` / `LastRetain(m)` / `LastQos(m)` | `List<int>` / `bool` / `int` | |

Behaviour :

- **The connection keeps itself alive** while the caller waits (`WaitMessage`, a PUBACK, a SUBACK) : a PINGREQ when nothing was sent for half the keep alive ; a broker that stays silent a whole keep alive after it is taken as gone, the connection is closed and `LastError` says so (a frozen broker is detected within 1.5 keep alive).
- **Nothing is lost while waiting for an acknowledgement** : messages that arrive meanwhile are queued and handed out, in order, by the next `WaitMessage`.
- Incoming QoS 1 messages are acknowledged (PUBACK), QoS 2 ones completed (PUBREC, PUBCOMP).
- TCP connect has a deadline ; reads and writes are restarted after a signal (the GC's stop-the-world) ; any I/O error closes the connection (`IsOpen` false) : the caller reconnects.

`tests/v3_test.sh` (its own Mosquitto, a throwaway CA) : 22 checks — binary payload of 258 bytes with NUL and 255 intact, QoS 1 both ways, retained message to a later subscriber, 50 messages queued during a PUBACK wait, idle 5 s with keep alive 2 s, frozen broker (SIGSTOP) detected in 3 s, killed client's binary last will published, right / wrong password, TLS with a client certificate, by IP and by name, a broker certificate from another CA refused, no client certificate refused, an address not in the certificate refused.

## Not yet

Publish QoS 2, MQTT 5 properties, multi-topic SUBSCRIBE in one packet,
session resumption across reconnects (clean session false is sent,
but in-flight QoS 1 messages are not replayed by this client).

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

# NOTICE — amalgame-messaging-mqtt

## Authorship

Copyright 2026 Bastien Mouget. Original work — see
`runtime/Amalgame_Messaging_MQTT.h`.

Part of the Amalgame ecosystem
([github.com/amalgame-lang/Amalgame](https://github.com/amalgame-lang/Amalgame)).
External contributions are paused at the ecosystem level; see the
main repo's `CONTRIBUTING.md` for the policy.

AI tools (Anthropic Claude) were used during development. Per
the project's authorship policy, AI is treated as a tool, not a
co-author at law.

## Licence

Apache License 2.0. See `LICENSE` for the full text.

## Third-party content

**None vendored.** This package implements the MQTT 3.1.1 wire
protocol directly in ~450 LoC of C against the cross-platform
socket layer that amc already ships. There is no `libmosquitto`
/ `libpaho-mqtt-c` / `libpaho-mqtt-cpp` dependency, no embedded
fork of upstream MQTT client code.

The MQTT 3.1.1 specification is an
[OASIS standard](https://docs.oasis-open.org/mqtt/mqtt/v3.1.1/mqtt-v3.1.1.html)
in the public domain.

## Trademarks

"MQTT" is a trademark of OASIS. This repository uses the name
solely to identify the protocol being implemented. No trademark
claim is asserted.

#!/bin/bash
# ─────────────────────────────────────────────────────
#  amalgame-messaging-mqtt v0.3.0 — options, binary, QoS 1, retain,
#  queue, keep alive, silent broker, last will, user / password, TLS.
#  Usage: ./tests/v3_test.sh [/path/to/amc]
#
#  Starts its own Mosquitto (mosquitto in PATH, or MOSQUITTO=...) on
#  free ports with an anonymous listener, a password listener and a
#  TLS listener that requires a client certificate (throwaway CA made
#  with openssl). Needs mosquitto_sub and mosquitto_passwd beside it.
# ─────────────────────────────────────────────────────
set -u
AMC="${1:-${AMC:-$(command -v amc)}}"
MOSQ="${MOSQUITTO:-$(command -v mosquitto)}"
SUB="$(command -v mosquitto_sub)"
PASSWD="$(command -v mosquitto_passwd)"
if [ -z "$MOSQ" ]; then echo "SKIP : no mosquitto"; exit 0; fi
SCRIPT_DIR="$(cd "$(dirname "$0")" && pwd)"
PKG_ROOT="$(cd "$SCRIPT_DIR/.." && pwd)"
AMC_REAL="$(readlink -f "$AMC")"
AMC_RUNTIME="${AMC_RUNTIME:-$(cd "$(dirname "$AMC_REAL")/.." && pwd)/share/amalgame/runtime}"
[ -d "$AMC_RUNTIME" ] || AMC_RUNTIME="$(dirname "$AMC_REAL")/runtime"
# Inside the package, readable by the broker (a system mosquitto may run
# confined, or as its own user, and not read a private /tmp directory).
W="$(mktemp -d "$PKG_ROOT/tests/.v3-XXXXXX")"; chmod 755 "$W"
trap 'kill $(jobs -p) 2>/dev/null; rm -rf "$W"' EXIT
PASS=0; FAIL=0
ok() { if [ "$1" = 0 ]; then echo "[PASS] $2"; PASS=$((PASS+1)); else echo "[FAIL] $2"; FAIL=$((FAIL+1)); fi; }

# Build the fixture against this working tree.
PKG_GIT="github.com/amalgame-lang/amalgame-messaging-mqtt"
FAKE_SHA="deadbeefcafebabe0000000000000000000000ab"
mkdir -p "$W/cache/$PKG_GIT" "$W/proj"
ln -s "$PKG_ROOT" "$W/cache/$PKG_GIT/v0.3.0_${FAKE_SHA:0:8}"
printf '[[package]]\nname = "amalgame-messaging-mqtt"\ngit  = "%s"\ntag  = "v0.3.0"\nrev  = "%s"\n' "$PKG_GIT" "$FAKE_SHA" > "$W/proj/amalgame.lock"
cp "$SCRIPT_DIR/mqtt_v3.am" "$W/proj/test.am"
export AMALGAME_PACKAGES_DIR="$W/cache"
(cd "$W/proj" && "$AMC" -o test test.am > amc.log 2>&1)
gcc -O2 -I"$AMC_RUNTIME" -I"$PKG_ROOT/runtime" "$W/proj/test.c" -lgc -lm -lcurl -ldl -lpthread -lssl -lcrypto -o "$W/t" 2> "$W/gcc.log"
if [ ! -x "$W/t" ]; then echo "[FAIL] build"; tail -20 "$W/proj/amc.log" "$W/gcc.log"; exit 1; fi
T="$W/t"

# Throwaway CA, broker certificate for 127.0.0.1 / localhost, client certificate.
cd "$W"
openssl req -x509 -newkey ec -pkeyopt ec_paramgen_curve:P-256 -nodes -days 2 -subj "/CN=test CA" -keyout ca.key -out ca.pem 2>/dev/null
openssl req -newkey ec -pkeyopt ec_paramgen_curve:P-256 -nodes -subj "/CN=localhost" -keyout srv.key -out srv.csr 2>/dev/null
printf 'subjectAltName=DNS:localhost,IP:127.0.0.1\n' > san.ext
openssl x509 -req -in srv.csr -CA ca.pem -CAkey ca.key -CAcreateserial -days 2 -extfile san.ext -out srv.pem 2>/dev/null
openssl req -newkey ec -pkeyopt ec_paramgen_curve:P-256 -nodes -subj "/CN=client" -keyout cli.key -out cli.csr 2>/dev/null
openssl x509 -req -in cli.csr -CA ca.pem -CAkey ca.key -CAcreateserial -days 2 -out cli.pem 2>/dev/null
openssl req -x509 -newkey ec -pkeyopt ec_paramgen_curve:P-256 -nodes -days 2 -subj "/CN=other CA" -keyout other.key -out other.pem 2>/dev/null
"$PASSWD" -c -b pw kairos s3cret 2>/dev/null
chmod 644 "$W"/*.pem "$W"/*.key "$W/pw" 2>/dev/null

P1=$((20000 + RANDOM % 20000)); P2=$((P1 + 1)); P3=$((P1 + 2))
cat > m.conf <<EOF
per_listener_settings true
listener $P1 127.0.0.1
allow_anonymous true
listener $P2 127.0.0.1
allow_anonymous false
password_file $W/pw
listener $P3
allow_anonymous true
cafile $W/ca.pem
certfile $W/srv.pem
keyfile $W/srv.key
require_certificate true
EOF
"$MOSQ" -c "$W/m.conf" > mosq.log 2>&1 & B=$!
for i in $(seq 1 30); do (echo > /dev/tcp/127.0.0.1/$P1) 2>/dev/null && break; sleep 0.1; done
if ! kill -0 $B 2>/dev/null; then echo "[FAIL] broker did not start"; cat mosq.log; exit 1; fi

echo "── binary, QoS 1, retain, queue, keep alive"
"$T" main $P1 | tee main.out
PASS=$((PASS + $(grep -c '^\[PASS\]' main.out))); FAIL=$((FAIL + $(grep -c '^\[FAIL\]' main.out)))

echo "── frozen broker"
"$T" silent $P1 > silent.out & S=$!
for i in $(seq 1 30); do grep -q READY silent.out && break; sleep 0.1; done
kill -STOP $B
t0=$(date +%s%N); wait $S; t1=$(date +%s%N)
kill -CONT $B
cat silent.out | grep -v READY
PASS=$((PASS + $(grep -c '^\[PASS\]' silent.out))); FAIL=$((FAIL + $(grep -c '^\[FAIL\]' silent.out)))
ms=$(( (t1 - t0) / 1000000 ))
ok $(grep -q "^\[PASS\] frozen" silent.out && [ $ms -le 4500 ]; echo $?) "detected in $ms ms (keep alive 2 s : at most 1 + 2 s)"

echo "── last will"
"$SUB" -p $P1 -t amctest/will -C 1 -W 5 -F '%x' > will.out & WS=$!
sleep 0.3
"$T" will $P1 > will.prog & WP=$!
for i in $(seq 1 30); do grep -q READY will.prog && break; sleep 0.1; done
kill -9 $WP
wait $WS
ok $([ "$(cat will.out)" = "0100c8" ]; echo $?) "killed client : the broker publishes its binary last will ($(cat will.out))"

echo "── user / password"
ok $([ "$("$T" auth $P2 kairos s3cret)" = "OPEN" ]; echo $?) "right password accepted"
R=$("$T" auth $P2 kairos wrong); echo "   $R"
ok $(echo "$R" | grep -q "REFUSED CONNECT refused (code 5 : not authorized)\|code 4"; echo $?) "wrong password refused, reason given"

echo "── TLS (client certificate required)"
R=$("$T" tls $P3 $W/ca.pem $W/cli.pem $W/cli.key); echo "   $R"
ok $([ "$R" = "OPEN roundtrip" ]; echo $?) "TLS with client certificate : binary QoS 1 round trip"
R=$("$T" tls $P3 $W/ca.pem $W/cli.pem $W/cli.key localhost); echo "   $R"
ok $([ "$R" = "OPEN roundtrip" ]; echo $?) "TLS by name (localhost in the certificate)"
R=$("$T" tls $P3 $W/other.pem $W/cli.pem $W/cli.key); echo "   $R"
ok $(echo "$R" | grep -q "REFUSED TLS : broker certificate refused"; echo $?) "broker certificate from another CA refused"
R=$("$T" tls $P3 $W/ca.pem "" ""); echo "   $R"
ok $(echo "$R" | grep -q "REFUSED"; echo $?) "no client certificate : refused by the broker"
R=$("$T" tls $P3 $W/ca.pem $W/cli.pem $W/cli.key 127.0.0.2 2>&1); echo "   $R"
ok $(echo "$R" | grep -q "REFUSED"; echo $?) "address not in the broker certificate refused"

kill $B 2>/dev/null
echo ""
echo "PASS: $PASS | FAIL: $FAIL"
[ $FAIL -eq 0 ]

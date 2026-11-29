/*
 * Amalgame Standard Library — Amalgame.Messaging.MQTT
 * Copyright (c) 2026 Bastien MOUGET
 * https://github.com/amalgame-lang/Amalgame
 *
 * MQTT 3.1.1 client speaking the wire protocol directly over TCP (or
 * TLS through OpenSSL). No MQTT client lib : every broker understands
 * 3.1.1 (Mosquitto, HiveMQ, EMQX, AWS IoT, Azure IoT Hub).
 *
 * Surface :
 *   Open(host, port, clientId)                    — plain, defaults
 *   Options() + Opt*(…) + Connect(host, port, id, opts)
 *       user / password, last will (binary or text, QoS, retain),
 *       keep alive, clean session, TLS (CA, client certificate,
 *       server name checked), connect / ack timeout
 *   Close / IsOpen / LastError
 *   Ping                                          — PINGREQ → PINGRESP
 *   Publish(topic, text)                          — QoS 0
 *   PublishWith(topic, text, qos, retain)         — QoS 0 or 1
 *   PublishBytes(topic, List<int>, qos, retain)   — binary-safe
 *   Subscribe(topic) / SubscribeQos(topic, qos)
 *   WaitMessage(timeout_ms) then LastTopic / LastPayload /
 *       LastPayloadBytes / LastRetain / LastQos
 *
 * The connection stays alive by itself : while the caller waits
 * (WaitMessage, a QoS 1 PUBACK, a SUBACK), a PINGREQ goes out when
 * nothing was sent for half the keep alive, and a broker that does
 * not answer within a keep alive is taken as gone (connection closed,
 * IsOpen false, LastError says so). A message that arrives while the
 * client waits for an acknowledgement is queued, not lost, and handed
 * out by the next WaitMessage. Incoming QoS 1 messages are
 * acknowledged (PUBACK), QoS 2 ones completed (PUBREC / PUBCOMP).
 * Any I/O error closes the connection : the caller reconnects.
 *
 * Threading : single-owner handle (one thread calls it).
 */

#ifndef AMALGAME_MESSAGING_MQTT_H
#define AMALGAME_MESSAGING_MQTT_H

#include "_runtime.h"
#include "Amalgame_Collections.h"
#include "Amalgame_Net.h"   /* cross-platform sockets + _amnet_init_once */
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <errno.h>
#include <openssl/ssl.h>
#include <openssl/err.h>
#include <openssl/x509v3.h>

#ifdef _WIN32
#  include <windows.h>
#else
#  include <sys/time.h>
#  include <poll.h>
#  include <fcntl.h>
#  include <signal.h>
#  include <time.h>
#endif

typedef struct _ammqtt_msg {
    char*               topic;
    unsigned char*      payload;
    size_t              len;
    int                 qos;
    int                 retain;
    struct _ammqtt_msg* next;
} _ammqtt_msg;

typedef struct AmalgameMQTTOpts {
    char*          user;
    char*          pass;
    int            has_user;
    int            has_pass;
    char*          will_topic;      /* NULL : no last will */
    unsigned char* will_payload;
    size_t         will_len;
    int            will_qos;
    int            will_retain;
    i64            keepalive;       /* seconds, 0 = none */
    int            clean;
    int            tls;
    char*          ca;              /* "" : the system store */
    char*          cert;            /* "" : no client certificate */
    char*          key;
    i64            timeout_ms;      /* connect, CONNACK, PUBACK, SUBACK */
} AmalgameMQTTOpts;

typedef struct AmalgameMQTT {
    int            fd;              /* socket fd; -1 = not connected */
    char*          last_error;
    char*          last_topic;
    char*          last_payload;
    i64            next_packet_id;  /* 1..65535 */
    unsigned char* last_bytes;
    size_t         last_len;
    int            last_retain;
    int            last_qos;
    SSL*           ssl;
    SSL_CTX*       ctx;
    i64            keepalive_ms;
    i64            last_send;       /* monotonic ms */
    i64            ping_sent;
    int            ping_out;
    i64            timeout_ms;
    _ammqtt_msg*   in_head;
    _ammqtt_msg*   in_tail;
} AmalgameMQTT;

/* ── Small helpers ──────────────────────────────────── */

static inline code_string _ammqtt_err_dup(const char* msg) {
    if (!msg) return NULL;
    size_t n = strlen(msg);
    char* p = (char*) code_alloc(n + 1);
    memcpy(p, msg, n + 1);
    return p;
}

static inline i64 _ammqtt_now(void) {
#ifdef _WIN32
    return (i64) GetTickCount64();
#else
    struct timespec ts;
    clock_gettime(CLOCK_MONOTONIC, &ts);
    return (i64) ts.tv_sec * 1000 + (i64) (ts.tv_nsec / 1000000);
#endif
}

/* A call cut by a signal (the GC stops the world with signals on Linux). */
static inline int _ammqtt_eintr(void) {
#ifdef _WIN32
    return 0;
#else
    return errno == EINTR;
#endif
}

static inline void _ammqtt_set_rcvtimeo(int fd, i64 ms) {
#ifdef _WIN32
    DWORD t = (DWORD) (ms > 0 ? ms : 0);
    setsockopt(fd, SOL_SOCKET, SO_RCVTIMEO, (const char*) &t, sizeof(t));
#else
    struct timeval tv;
    if (ms <= 0) { tv.tv_sec = 0; tv.tv_usec = 0; }
    else         { tv.tv_sec = (time_t) (ms / 1000);
                   tv.tv_usec = (suseconds_t) ((ms % 1000) * 1000); }
    setsockopt(fd, SOL_SOCKET, SO_RCVTIMEO, &tv, sizeof(tv));
#endif
}

static inline void _ammqtt_set_sndtimeo(int fd, i64 ms) {
#ifdef _WIN32
    DWORD t = (DWORD) (ms > 0 ? ms : 0);
    setsockopt(fd, SOL_SOCKET, SO_SNDTIMEO, (const char*) &t, sizeof(t));
#else
    struct timeval tv;
    tv.tv_sec = (time_t) (ms / 1000);
    tv.tv_usec = (suseconds_t) ((ms % 1000) * 1000);
    setsockopt(fd, SOL_SOCKET, SO_SNDTIMEO, &tv, sizeof(tv));
#endif
}

static inline unsigned char* _ammqtt_list_bytes(AmalgameList* xs, size_t* n) {
    *n = 0;
    if (!xs) return NULL;
    size_t c = (size_t) AmalgameList_count(xs);
    unsigned char* b = (unsigned char*) code_alloc(c + 1);
    for (size_t i = 0; i < c; i++) b[i] = (unsigned char) ((intptr_t) AmalgameList_get(xs, (int) i) & 0xFF);
    *n = c;
    return b;
}

/* The connection is unusable : close it, say why. */
static inline void _ammqtt_drop(AmalgameMQTT* m, const char* why) {
    if (why) m->last_error = _ammqtt_err_dup(why);
    if (m->ssl) { SSL_free(m->ssl); m->ssl = NULL; }
    if (m->ctx) { SSL_CTX_free(m->ctx); m->ctx = NULL; }
    if (m->fd >= 0) { _amnet_close_socket(m->fd); m->fd = -1; }
}

static inline const char* _ammqtt_ssl_err(char* buf, size_t n) {
    unsigned long e = ERR_get_error();
    if (e == 0) { snprintf(buf, n, "TLS error"); return buf; }
    ERR_error_string_n(e, buf, n);
    return buf;
}

/* ── Raw I/O (plain or TLS) ─────────────────────────── */

static inline int _ammqtt_send_all(AmalgameMQTT* m, const unsigned char* buf, size_t n) {
    size_t off = 0;
    while (off < n) {
        if (m->ssl) {
            int k = SSL_write(m->ssl, buf + off, (int) (n - off));
            if (k <= 0) {
                int e = SSL_get_error(m->ssl, k);
                if ((e == SSL_ERROR_SYSCALL || e == SSL_ERROR_WANT_WRITE || e == SSL_ERROR_WANT_READ) && _ammqtt_eintr()) continue;
                return -1;
            }
            off += (size_t) k;
        } else {
#ifdef MSG_NOSIGNAL
            ssize_t k = send(m->fd, (const char*) buf + off, n - off, MSG_NOSIGNAL);
#else
            ssize_t k = send(m->fd, (const char*) buf + off, n - off, 0);
#endif
            if (k < 0 && _ammqtt_eintr()) continue;
            if (k <= 0) return -1;
            off += (size_t) k;
        }
    }
    m->last_send = _ammqtt_now();
    return 0;
}

/* Exactly n bytes ; the socket's receive timeout bounds a stalled peer. */
static inline int _ammqtt_recv_all(AmalgameMQTT* m, unsigned char* buf, size_t n) {
    size_t off = 0;
    while (off < n) {
        if (m->ssl) {
            int k = SSL_read(m->ssl, buf + off, (int) (n - off));
            if (k <= 0) {
                int e = SSL_get_error(m->ssl, k);
                if ((e == SSL_ERROR_SYSCALL || e == SSL_ERROR_WANT_READ) && _ammqtt_eintr()) continue;
                return -1;
            }
            off += (size_t) k;
        } else {
            ssize_t k = recv(m->fd, (char*) buf + off, n - off, 0);
            if (k < 0 && _ammqtt_eintr()) continue;
            if (k <= 0) return -1;
            off += (size_t) k;
        }
    }
    return 0;
}

/* 1 readable, 0 nothing within ms, -1 error. */
static inline int _ammqtt_wait_readable(AmalgameMQTT* m, i64 ms) {
    if (m->ssl && SSL_pending(m->ssl) > 0) return 1;
#ifdef _WIN32
    WSAPOLLFD p; p.fd = (SOCKET) m->fd; p.events = POLLRDNORM; p.revents = 0;
    int r = WSAPoll(&p, 1, (INT) ms);
#else
    struct pollfd p; p.fd = m->fd; p.events = POLLIN; p.revents = 0;
    int r = poll(&p, 1, (int) ms);
    if (r < 0 && _ammqtt_eintr()) return 0;
#endif
    if (r < 0) return -1;
    return r > 0 ? 1 : 0;
}

/* MQTT "remaining length" — 1..4 bytes, base 128. */
static inline size_t _ammqtt_encode_remlen(size_t n, unsigned char* out) {
    size_t i = 0;
    do {
        unsigned char byte = (unsigned char) (n & 0x7F);
        n >>= 7;
        if (n > 0) byte |= 0x80;
        out[i++] = byte;
    } while (n > 0 && i < 4);
    return i;
}

/* One packet within ms : 1 read (*hdr, *body, *len), 0 none, -1 error
 * (connection dropped). The first byte is waited for up to ms ; the
 * rest of the packet comes under the connection's I/O timeout. */
static inline int _ammqtt_read_packet(AmalgameMQTT* m, i64 ms, unsigned char* hdr, unsigned char** body, size_t* len) {
    if (m->fd < 0) return -1;
    int w = _ammqtt_wait_readable(m, ms < 0 ? 0 : ms);
    if (w < 0) { _ammqtt_drop(m, "poll failed"); return -1; }
    if (w == 0) return 0;
    unsigned char h;
    if (m->ssl) {
        /* Readable may be a TLS record without application data (a
         * TLS 1.3 session ticket) : bound the first read by the slice. */
        _ammqtt_set_rcvtimeo(m->fd, ms > 0 ? ms : 1);
        int k = SSL_read(m->ssl, &h, 1);
        int e = k <= 0 ? SSL_get_error(m->ssl, k) : 0;
        int er = errno;
        _ammqtt_set_rcvtimeo(m->fd, m->timeout_ms);
        if (k <= 0) {
            if (e == SSL_ERROR_WANT_READ || (e == SSL_ERROR_SYSCALL && (er == EAGAIN || er == EWOULDBLOCK || er == EINTR))) return 0;
            if (e == SSL_ERROR_ZERO_RETURN) { _ammqtt_drop(m, "connection closed by the broker"); return -1; }
            _ammqtt_drop(m, "connection lost (TLS read)");
            return -1;
        }
    } else {
        ssize_t k;
        do { k = recv(m->fd, (char*) &h, 1, 0); } while (k < 0 && _ammqtt_eintr());
        if (k == 0) { _ammqtt_drop(m, "connection closed by the broker"); return -1; }
        if (k < 0) { _ammqtt_drop(m, "connection lost"); return -1; }
    }
    size_t mult = 1, val = 0;
    int i = 0;
    for (;;) {
        unsigned char b;
        if (_ammqtt_recv_all(m, &b, 1) < 0) { _ammqtt_drop(m, "connection lost in a packet"); return -1; }
        val += (size_t) (b & 0x7F) * mult;
        if ((b & 0x80) == 0) break;
        mult *= 128;
        if (++i >= 4) { _ammqtt_drop(m, "malformed remaining length"); return -1; }
    }
    unsigned char* bd = (unsigned char*) code_alloc(val + 1);
    if (val > 0 && _ammqtt_recv_all(m, bd, val) < 0) { _ammqtt_drop(m, "connection lost in a packet"); return -1; }
    bd[val] = 0;
    *hdr = h;
    *body = bd;
    *len = val;
    return 1;
}

static inline void _ammqtt_put16(unsigned char* p, size_t* pos, size_t v) {
    p[(*pos)++] = (unsigned char) ((v >> 8) & 0xFF);
    p[(*pos)++] = (unsigned char) (v & 0xFF);
}

static inline int _ammqtt_send_ack(AmalgameMQTT* m, unsigned char type, size_t pid) {
    unsigned char a[4] = { type, 0x02, (unsigned char) ((pid >> 8) & 0xFF), (unsigned char) (pid & 0xFF) };
    return _ammqtt_send_all(m, a, 4);
}

/* Handle a packet that is not the one the caller waits for : a PUBLISH
 * is acknowledged as its QoS asks and queued ; PINGRESP clears the ping
 * in flight ; PUBREL is completed. Returns the packet type, -1 when the
 * connection dropped. */
static inline int _ammqtt_dispatch(AmalgameMQTT* m, unsigned char hdr, unsigned char* body, size_t len) {
    unsigned char type = (unsigned char) (hdr >> 4);
    if (type == 3) {
        int qos = (hdr >> 1) & 0x03;
        if (len < 2) { _ammqtt_drop(m, "PUBLISH too short"); return -1; }
        size_t tlen = ((size_t) body[0] << 8) | (size_t) body[1];
        size_t start = 2 + tlen + (qos > 0 ? 2 : 0);
        if (start > len) { _ammqtt_drop(m, "PUBLISH topic overruns body"); return -1; }
        if (qos > 0) {
            size_t pid = ((size_t) body[2 + tlen] << 8) | (size_t) body[3 + tlen];
            if (_ammqtt_send_ack(m, qos == 1 ? 0x40 : 0x50, pid) < 0) { _ammqtt_drop(m, "PUBACK send failed"); return -1; }
        }
        _ammqtt_msg* x = (_ammqtt_msg*) code_alloc(sizeof(_ammqtt_msg));
        x->topic = (char*) code_alloc(tlen + 1);
        memcpy(x->topic, body + 2, tlen);
        x->topic[tlen] = 0;
        x->len = len - start;
        x->payload = (unsigned char*) code_alloc(x->len + 1);
        if (x->len > 0) memcpy(x->payload, body + start, x->len);
        x->payload[x->len] = 0;
        x->qos = qos;
        x->retain = hdr & 0x01;
        x->next = NULL;
        if (m->in_tail) m->in_tail->next = x; else m->in_head = x;
        m->in_tail = x;
        return 3;
    }
    if (type == 13) { m->ping_out = 0; return 13; }
    if (type == 6 && len >= 2) {  /* PUBREL → PUBCOMP */
        size_t pid = ((size_t) body[0] << 8) | (size_t) body[1];
        if (_ammqtt_send_ack(m, 0x70, pid) < 0) { _ammqtt_drop(m, "PUBCOMP send failed"); return -1; }
        return 6;
    }
    return type;
}

/* Keep the connection alive : a PINGREQ when nothing went out for half
 * the keep alive ; a broker silent for a whole keep alive after it is
 * gone. Returns how long the caller may wait before the next check
 * (ms), or -1 when the connection was dropped. */
static inline i64 _ammqtt_keepalive(AmalgameMQTT* m) {
    if (m->fd < 0) return -1;
    if (m->keepalive_ms <= 0) return 3600000;
    i64 now = _ammqtt_now();
    if (m->ping_out) {
        i64 left = m->ping_sent + m->keepalive_ms - now;
        if (left <= 0) {
            char b[96];
            snprintf(b, sizeof(b), "broker silent for %lld s (no PINGRESP)", (long long) (m->keepalive_ms / 1000));
            _ammqtt_drop(m, b);
            return -1;
        }
        return left;
    }
    i64 half = m->keepalive_ms / 2;
    i64 due = m->last_send + half - now;
    if (due <= 0) {
        unsigned char req[2] = { 0xC0, 0x00 };
        if (_ammqtt_send_all(m, req, 2) < 0) { _ammqtt_drop(m, "PINGREQ send failed"); return -1; }
        m->ping_out = 1;
        m->ping_sent = _ammqtt_now();
        return m->keepalive_ms;
    }
    return due;
}

/* Read packets until one of `want_type` with packet id `pid` arrives,
 * within timeout_ms. Other packets are dispatched (messages queued).
 * 1 found (*body/*len), 0 timeout, -1 dropped. */
static inline int _ammqtt_wait_for(AmalgameMQTT* m, int want_type, i64 pid, i64 timeout_ms, unsigned char** obody, size_t* olen) {
    i64 deadline = _ammqtt_now() + timeout_ms;
    for (;;) {
        i64 slice = _ammqtt_keepalive(m);
        if (slice < 0) return -1;
        i64 left = deadline - _ammqtt_now();
        if (left <= 0) return 0;
        if (slice > left) slice = left;
        unsigned char hdr; unsigned char* body; size_t len;
        int r = _ammqtt_read_packet(m, slice, &hdr, &body, &len);
        if (r < 0) return -1;
        if (r == 0) continue;
        int type = hdr >> 4;
        if (type == want_type && len >= 2 && (i64) ((((size_t) body[0]) << 8) | (size_t) body[1]) == pid) {
            if (obody) *obody = body;
            if (olen) *olen = len;
            return 1;
        }
        if (_ammqtt_dispatch(m, hdr, body, len) < 0) return -1;
    }
}

static inline i64 _ammqtt_next_id(AmalgameMQTT* m) {
    i64 pid = m->next_packet_id;
    m->next_packet_id = (pid >= 65535) ? 1 : pid + 1;
    return pid;
}

/* ── Options ────────────────────────────────────────── */

static inline AmalgameMQTTOpts* Amalgame_Messaging_MQTT_Options(void) {
    AmalgameMQTTOpts* o = (AmalgameMQTTOpts*) code_alloc(sizeof(AmalgameMQTTOpts));
    memset(o, 0, sizeof(*o));
    o->keepalive = 60;
    o->clean = 1;
    o->timeout_ms = 10000;
    o->ca = (char*) ""; o->cert = (char*) ""; o->key = (char*) "";
    return o;
}

static inline void Amalgame_Messaging_MQTT_OptUser(AmalgameMQTTOpts* o, code_string user, code_string pass) {
    if (!o) return;
    o->user = (char*) _ammqtt_err_dup(user ? user : "");
    o->has_user = user && *user;
    o->pass = (char*) _ammqtt_err_dup(pass ? pass : "");
    o->has_pass = o->has_user && pass && *pass;
}

static inline void Amalgame_Messaging_MQTT_OptWill(AmalgameMQTTOpts* o, code_string topic, AmalgameList* payload, i64 qos, code_bool retain) {
    if (!o || !topic || !*topic) return;
    o->will_topic = (char*) _ammqtt_err_dup(topic);
    o->will_payload = _ammqtt_list_bytes(payload, &o->will_len);
    o->will_qos = (int) (qos < 0 ? 0 : (qos > 2 ? 2 : qos));
    o->will_retain = retain ? 1 : 0;
}

static inline void Amalgame_Messaging_MQTT_OptWillText(AmalgameMQTTOpts* o, code_string topic, code_string payload, i64 qos, code_bool retain) {
    if (!o || !topic || !*topic) return;
    o->will_topic = (char*) _ammqtt_err_dup(topic);
    const char* p = payload ? payload : "";
    o->will_len = strlen(p);
    o->will_payload = (unsigned char*) _ammqtt_err_dup(p);
    o->will_qos = (int) (qos < 0 ? 0 : (qos > 2 ? 2 : qos));
    o->will_retain = retain ? 1 : 0;
}

static inline void Amalgame_Messaging_MQTT_OptKeepAlive(AmalgameMQTTOpts* o, i64 seconds) {
    if (o) o->keepalive = seconds < 0 ? 0 : (seconds > 65535 ? 65535 : seconds);
}

static inline void Amalgame_Messaging_MQTT_OptClean(AmalgameMQTTOpts* o, code_bool clean) {
    if (o) o->clean = clean ? 1 : 0;
}

/* TLS : caFile "" trusts the system store ; certFile / keyFile "" : no
 * client certificate. The server name (or IP) is always checked. */
static inline void Amalgame_Messaging_MQTT_OptTls(AmalgameMQTTOpts* o, code_string caFile, code_string certFile, code_string keyFile) {
    if (!o) return;
    o->tls = 1;
    o->ca = (char*) _ammqtt_err_dup(caFile ? caFile : "");
    o->cert = (char*) _ammqtt_err_dup(certFile ? certFile : "");
    o->key = (char*) _ammqtt_err_dup(keyFile ? keyFile : "");
}

static inline void Amalgame_Messaging_MQTT_OptTimeout(AmalgameMQTTOpts* o, i64 ms) {
    if (o) o->timeout_ms = ms < 100 ? 100 : ms;
}

/* ── Lifecycle ──────────────────────────────────────── */

static inline AmalgameMQTT* _ammqtt_new(void) {
    AmalgameMQTT* m = (AmalgameMQTT*) code_alloc(sizeof(AmalgameMQTT));
    memset(m, 0, sizeof(*m));
    m->fd = -1;
    m->next_packet_id = 1;
    m->timeout_ms = 10000;
    return m;
}

/* TCP connect with a deadline, every address of the name tried. */
static inline int _ammqtt_tcp(AmalgameMQTT* m, const char* host, i64 port, i64 timeout_ms) {
    char portStr[16];
    snprintf(portStr, sizeof(portStr), "%lld", (long long) port);
    struct addrinfo hints;
    memset(&hints, 0, sizeof(hints));
    hints.ai_family   = AF_UNSPEC;
    hints.ai_socktype = SOCK_STREAM;
    struct addrinfo* res = NULL;
    if (getaddrinfo(host, portStr, &hints, &res) != 0) { m->last_error = _ammqtt_err_dup("cannot resolve the broker host"); return -1; }
    int fd = -1;
    for (struct addrinfo* a = res; a; a = a->ai_next) {
        fd = (int) socket(a->ai_family, a->ai_socktype, a->ai_protocol);
        if (fd < 0) continue;
#ifdef _WIN32
        u_long nb = 1; ioctlsocket((SOCKET) fd, FIONBIO, &nb);
#else
        int fl = fcntl(fd, F_GETFL, 0); fcntl(fd, F_SETFL, fl | O_NONBLOCK);
#endif
        int rc = connect(fd, a->ai_addr, (int) a->ai_addrlen);
        int ok = rc == 0;
        if (!ok) {
#ifdef _WIN32
            int pending = WSAGetLastError() == WSAEWOULDBLOCK;
#else
            int pending = errno == EINPROGRESS;
#endif
            if (pending) {
                i64 deadline = _ammqtt_now() + timeout_ms;
                for (;;) {
                    i64 left = deadline - _ammqtt_now();
                    if (left <= 0) break;
#ifdef _WIN32
                    WSAPOLLFD p; p.fd = (SOCKET) fd; p.events = POLLWRNORM; p.revents = 0;
                    int r = WSAPoll(&p, 1, (INT) left);
#else
                    struct pollfd p; p.fd = fd; p.events = POLLOUT; p.revents = 0;
                    int r = poll(&p, 1, (int) left);
                    if (r < 0 && _ammqtt_eintr()) continue;
#endif
                    if (r > 0) {
                        int err = 0; socklen_t el = sizeof(err);
                        getsockopt(fd, SOL_SOCKET, SO_ERROR, (char*) &err, &el);
                        ok = err == 0;
                    }
                    break;
                }
            }
        }
        if (ok) {
#ifdef _WIN32
            u_long bl = 0; ioctlsocket((SOCKET) fd, FIONBIO, &bl);
#else
            fcntl(fd, F_SETFL, fl);
#endif
            break;
        }
        _amnet_close_socket(fd);
        fd = -1;
    }
    freeaddrinfo(res);
    if (fd < 0) { m->last_error = _ammqtt_err_dup("cannot connect to the broker"); return -1; }
    m->fd = fd;
    _ammqtt_set_rcvtimeo(fd, timeout_ms);
    _ammqtt_set_sndtimeo(fd, timeout_ms);
    return 0;
}

static inline int _ammqtt_is_ip(const char* host) {
    unsigned char buf[16];
    return inet_pton(AF_INET, host, buf) == 1 || inet_pton(AF_INET6, host, buf) == 1;
}

static inline int _ammqtt_tls(AmalgameMQTT* m, const char* host, AmalgameMQTTOpts* o) {
    char eb[256];
    char b[400];
    OPENSSL_init_ssl(0, NULL);
    ERR_clear_error();
    m->ctx = SSL_CTX_new(TLS_client_method());
    if (!m->ctx) { _ammqtt_drop(m, "TLS context failed"); return -1; }
    SSL_CTX_set_min_proto_version(m->ctx, TLS1_2_VERSION);
    SSL_CTX_set_verify(m->ctx, SSL_VERIFY_PEER, NULL);
    int ok = (o->ca && *o->ca) ? SSL_CTX_load_verify_locations(m->ctx, o->ca, NULL) : SSL_CTX_set_default_verify_paths(m->ctx);
    if (ok != 1) { snprintf(b, sizeof(b), "TLS : cannot load the CA (%s)", _ammqtt_ssl_err(eb, sizeof(eb))); _ammqtt_drop(m, b); return -1; }
    if (o->cert && *o->cert) {
        if (SSL_CTX_use_certificate_chain_file(m->ctx, o->cert) != 1 || SSL_CTX_use_PrivateKey_file(m->ctx, (o->key && *o->key) ? o->key : o->cert, SSL_FILETYPE_PEM) != 1
            || SSL_CTX_check_private_key(m->ctx) != 1) {
            snprintf(b, sizeof(b), "TLS : client certificate or key refused (%s)", _ammqtt_ssl_err(eb, sizeof(eb)));
            _ammqtt_drop(m, b);
            return -1;
        }
    }
    m->ssl = SSL_new(m->ctx);
    if (!m->ssl) { _ammqtt_drop(m, "TLS session failed"); return -1; }
    SSL_set_fd(m->ssl, m->fd);
    if (_ammqtt_is_ip(host)) {
        X509_VERIFY_PARAM_set1_ip_asc(SSL_get0_param(m->ssl), host);
    } else {
        SSL_set_tlsext_host_name(m->ssl, host);
        SSL_set1_host(m->ssl, host);
    }
    for (;;) {
        int r = SSL_connect(m->ssl);
        if (r == 1) break;
        int e = SSL_get_error(m->ssl, r);
        if ((e == SSL_ERROR_SYSCALL || e == SSL_ERROR_WANT_READ || e == SSL_ERROR_WANT_WRITE) && _ammqtt_eintr()) continue;
        long v = SSL_get_verify_result(m->ssl);
        if (v != X509_V_OK) snprintf(b, sizeof(b), "TLS : broker certificate refused (%s)", X509_verify_cert_error_string(v));
        else snprintf(b, sizeof(b), "TLS handshake failed (%s)", _ammqtt_ssl_err(eb, sizeof(eb)));
        _ammqtt_drop(m, b);
        return -1;
    }
    return 0;
}

/* Connect to host:port with the given options and complete the
 * CONNECT / CONNACK handshake. Returns a non-NULL handle even on
 * failure — check IsOpen, LastError says why. */
static inline AmalgameMQTT* Amalgame_Messaging_MQTT_Connect(code_string host, i64 port, code_string clientId, AmalgameMQTTOpts* o) {
    _amnet_init_once();
#ifndef _WIN32
    { struct sigaction sa; if (sigaction(SIGPIPE, NULL, &sa) == 0 && sa.sa_handler == SIG_DFL) signal(SIGPIPE, SIG_IGN); }
#endif
    AmalgameMQTT* m = _ammqtt_new();
    if (!o) o = Amalgame_Messaging_MQTT_Options();
    m->timeout_ms = o->timeout_ms;
    m->keepalive_ms = o->keepalive * 1000;
    if (!host || !*host) { m->last_error = _ammqtt_err_dup("host is empty"); return m; }
    if (_ammqtt_tcp(m, host, port, o->timeout_ms) < 0) return m;
    if (o->tls && _ammqtt_tls(m, host, o) < 0) return m;

    const char* cid = clientId ? clientId : "";
    size_t cidLen = strlen(cid);
    size_t need = 10 + 2 + cidLen;
    unsigned char flags = 0;
    if (o->clean) flags |= 0x02;
    if (o->will_topic) {
        flags |= (unsigned char) (0x04 | (o->will_qos << 3));
        if (o->will_retain) flags |= 0x20;
        need += 2 + strlen(o->will_topic) + 2 + o->will_len;
    }
    if (o->has_user) { flags |= 0x80; need += 2 + strlen(o->user); }
    if (o->has_pass) { flags |= 0x40; need += 2 + strlen(o->pass); }

    unsigned char rl[4];
    size_t rn = _ammqtt_encode_remlen(need, rl);
    unsigned char* pkt = (unsigned char*) code_alloc(1 + rn + need);
    size_t pos = 0;
    pkt[pos++] = 0x10;
    memcpy(pkt + pos, rl, rn); pos += rn;
    _ammqtt_put16(pkt, &pos, 4);
    memcpy(pkt + pos, "MQTT", 4); pos += 4;
    pkt[pos++] = 0x04;
    pkt[pos++] = flags;
    _ammqtt_put16(pkt, &pos, (size_t) o->keepalive);
    _ammqtt_put16(pkt, &pos, cidLen);
    memcpy(pkt + pos, cid, cidLen); pos += cidLen;
    if (o->will_topic) {
        size_t wl = strlen(o->will_topic);
        _ammqtt_put16(pkt, &pos, wl);
        memcpy(pkt + pos, o->will_topic, wl); pos += wl;
        _ammqtt_put16(pkt, &pos, o->will_len);
        if (o->will_len) memcpy(pkt + pos, o->will_payload, o->will_len);
        pos += o->will_len;
    }
    if (o->has_user) { size_t l = strlen(o->user); _ammqtt_put16(pkt, &pos, l); memcpy(pkt + pos, o->user, l); pos += l; }
    if (o->has_pass) { size_t l = strlen(o->pass); _ammqtt_put16(pkt, &pos, l); memcpy(pkt + pos, o->pass, l); pos += l; }

    if (_ammqtt_send_all(m, pkt, pos) < 0) { _ammqtt_drop(m, "CONNECT send failed"); return m; }
    unsigned char hdr; unsigned char* body; size_t len;
    int r = _ammqtt_read_packet(m, o->timeout_ms, &hdr, &body, &len);
    if (r == 0) { _ammqtt_drop(m, "no CONNACK from the broker"); return m; }
    if (r < 0) return m;
    if (hdr != 0x20 || len != 2) { _ammqtt_drop(m, "unexpected CONNACK"); return m; }
    if (body[1] != 0x00) {
        static const char* why[] = { "", "unacceptable protocol version", "client id rejected", "server unavailable", "bad user name or password", "not authorized" };
        char b[96];
        snprintf(b, sizeof(b), "CONNECT refused (code %u : %s)", (unsigned) body[1], body[1] <= 5 ? why[body[1]] : "unknown");
        _ammqtt_drop(m, b);
        return m;
    }
    m->last_error = NULL;
    return m;
}

/* Plain connection, clean session, 60 s keep alive. */
static inline AmalgameMQTT* Amalgame_Messaging_MQTT_Open(code_string host, i64 port, code_string clientId) {
    return Amalgame_Messaging_MQTT_Connect(host, port, clientId, NULL);
}

/* DISCONNECT (the broker then drops the last will) and close. Idempotent. */
static inline void Amalgame_Messaging_MQTT_Close(AmalgameMQTT* m) {
    if (m && m->fd >= 0) {
        unsigned char dc[2] = { 0xE0, 0x00 };
        _ammqtt_send_all(m, dc, 2);
        if (m->ssl) SSL_shutdown(m->ssl);
        _ammqtt_drop(m, NULL);
    }
}

static inline code_bool Amalgame_Messaging_MQTT_IsOpen(AmalgameMQTT* m) {
    return (m && m->fd >= 0) ? 1 : 0;
}

static inline code_string Amalgame_Messaging_MQTT_LastError(AmalgameMQTT* m) {
    if (!m) return "";
    return m->last_error ? m->last_error : "";
}

/* ── PINGREQ / PINGRESP ─────────────────────────────── */

static inline code_bool Amalgame_Messaging_MQTT_Ping(AmalgameMQTT* m) {
    if (!m || m->fd < 0) return 0;
    unsigned char req[2] = { 0xC0, 0x00 };
    if (_ammqtt_send_all(m, req, 2) < 0) { _ammqtt_drop(m, "PINGREQ send failed"); return 0; }
    m->ping_out = 1;
    m->ping_sent = _ammqtt_now();
    i64 deadline = _ammqtt_now() + m->timeout_ms;
    while (m->ping_out) {
        i64 left = deadline - _ammqtt_now();
        if (left <= 0) { m->last_error = _ammqtt_err_dup("no PINGRESP"); return 0; }
        unsigned char hdr; unsigned char* body; size_t len;
        int r = _ammqtt_read_packet(m, left, &hdr, &body, &len);
        if (r < 0) return 0;
        if (r > 0 && _ammqtt_dispatch(m, hdr, body, len) < 0) return 0;
    }
    return 1;
}

/* ── Publish ────────────────────────────────────────── */

static inline code_bool _ammqtt_publish(AmalgameMQTT* m, const char* topic, const unsigned char* p, size_t plen, i64 qos, code_bool retain) {
    if (!m) return 0;
    if (m->fd < 0) { m->last_error = _ammqtt_err_dup("not connected"); return 0; }
    if (qos < 0) qos = 0;
    if (qos > 1) { m->last_error = _ammqtt_err_dup("publish QoS 2 not supported (0 or 1)"); return 0; }
    const char* t = topic ? topic : "";
    size_t tlen = strlen(t);
    size_t need = 2 + tlen + (qos > 0 ? 2 : 0) + plen;
    unsigned char rl[4];
    size_t rn = _ammqtt_encode_remlen(need, rl);
    unsigned char* pkt = (unsigned char*) code_alloc(1 + rn + need);
    size_t pos = 0;
    pkt[pos++] = (unsigned char) (0x30 | (qos << 1) | (retain ? 1 : 0));
    memcpy(pkt + pos, rl, rn); pos += rn;
    _ammqtt_put16(pkt, &pos, tlen);
    memcpy(pkt + pos, t, tlen); pos += tlen;
    i64 pid = 0;
    if (qos > 0) { pid = _ammqtt_next_id(m); _ammqtt_put16(pkt, &pos, (size_t) pid); }
    if (plen > 0) memcpy(pkt + pos, p, plen);
    pos += plen;
    if (_ammqtt_send_all(m, pkt, pos) < 0) { _ammqtt_drop(m, "PUBLISH send failed"); return 0; }
    if (qos == 0) return 1;
    int r = _ammqtt_wait_for(m, 4, pid, m->timeout_ms, NULL, NULL);
    if (r == 0) { m->last_error = _ammqtt_err_dup("no PUBACK from the broker"); return 0; }
    return r > 0 ? 1 : 0;
}

/* QoS 0, not retained (text payload). */
static inline code_bool Amalgame_Messaging_MQTT_Publish(AmalgameMQTT* m, code_string topic, code_string payload) {
    const char* p = payload ? payload : "";
    return _ammqtt_publish(m, topic, (const unsigned char*) p, strlen(p), 0, 0);
}

/* QoS 0 or 1 (1 : returns once the broker acknowledged), retain flag. */
static inline code_bool Amalgame_Messaging_MQTT_PublishWith(AmalgameMQTT* m, code_string topic, code_string payload, i64 qos, code_bool retain) {
    const char* p = payload ? payload : "";
    return _ammqtt_publish(m, topic, (const unsigned char*) p, strlen(p), qos, retain);
}

/* Binary-safe payload (a List<int> of bytes 0..255). */
static inline code_bool Amalgame_Messaging_MQTT_PublishBytes(AmalgameMQTT* m, code_string topic, AmalgameList* payload, i64 qos, code_bool retain) {
    size_t n = 0;
    unsigned char* b = _ammqtt_list_bytes(payload, &n);
    return _ammqtt_publish(m, topic, b, n, qos, retain);
}

/* ── Subscribe ──────────────────────────────────────── */

static inline code_bool Amalgame_Messaging_MQTT_SubscribeQos(AmalgameMQTT* m, code_string topic, i64 qos) {
    if (!m) return 0;
    if (m->fd < 0) { m->last_error = _ammqtt_err_dup("not connected"); return 0; }
    const char* t = topic ? topic : "";
    size_t tlen = strlen(t);
    if (tlen == 0) { m->last_error = _ammqtt_err_dup("subscribe topic is empty"); return 0; }
    if (qos < 0) qos = 0;
    if (qos > 2) qos = 2;
    i64 pid = _ammqtt_next_id(m);
    size_t need = 2 + 2 + tlen + 1;
    unsigned char rl[4];
    size_t rn = _ammqtt_encode_remlen(need, rl);
    unsigned char* pkt = (unsigned char*) code_alloc(1 + rn + need);
    size_t pos = 0;
    pkt[pos++] = 0x82;
    memcpy(pkt + pos, rl, rn); pos += rn;
    _ammqtt_put16(pkt, &pos, (size_t) pid);
    _ammqtt_put16(pkt, &pos, tlen);
    memcpy(pkt + pos, t, tlen); pos += tlen;
    pkt[pos++] = (unsigned char) qos;
    if (_ammqtt_send_all(m, pkt, pos) < 0) { _ammqtt_drop(m, "SUBSCRIBE send failed"); return 0; }
    unsigned char* body = NULL; size_t len = 0;
    int r = _ammqtt_wait_for(m, 9, pid, m->timeout_ms, &body, &len);
    if (r == 0) { m->last_error = _ammqtt_err_dup("no SUBACK from the broker"); return 0; }
    if (r < 0) return 0;
    if (len < 3 || body[2] == 0x80) { m->last_error = _ammqtt_err_dup("SUBACK : subscription refused by the broker"); return 0; }
    return 1;
}

static inline code_bool Amalgame_Messaging_MQTT_Subscribe(AmalgameMQTT* m, code_string topic) {
    return Amalgame_Messaging_MQTT_SubscribeQos(m, topic, 0);
}

/* ── Receive ────────────────────────────────────────── */

/* The next message, queued or within timeout_ms (<= 0 : wait until one
 * comes or the connection drops). true : LastTopic / LastPayload /
 * LastPayloadBytes / LastRetain / LastQos describe it. false : timeout,
 * or the connection dropped (IsOpen false, LastError says why). */
static inline code_bool Amalgame_Messaging_MQTT_WaitMessage(AmalgameMQTT* m, i64 timeout_ms) {
    if (!m) return 0;
    i64 deadline = timeout_ms > 0 ? _ammqtt_now() + timeout_ms : 0;
    while (!m->in_head) {
        if (m->fd < 0) return 0;
        i64 slice = _ammqtt_keepalive(m);
        if (slice < 0) return 0;
        if (timeout_ms > 0) {
            i64 left = deadline - _ammqtt_now();
            if (left <= 0) return 0;
            if (slice > left) slice = left;
        }
        unsigned char hdr; unsigned char* body; size_t len;
        int r = _ammqtt_read_packet(m, slice, &hdr, &body, &len);
        if (r < 0) return 0;
        if (r > 0 && _ammqtt_dispatch(m, hdr, body, len) < 0) return 0;
    }
    _ammqtt_msg* x = m->in_head;
    m->in_head = x->next;
    if (!m->in_head) m->in_tail = NULL;
    m->last_topic = x->topic;
    m->last_bytes = x->payload;
    m->last_len = x->len;
    m->last_payload = (char*) x->payload;
    m->last_retain = x->retain;
    m->last_qos = x->qos;
    return 1;
}

static inline code_string Amalgame_Messaging_MQTT_LastTopic(AmalgameMQTT* m) {
    if (!m || !m->last_topic) return "";
    return m->last_topic;
}

/* The payload as text (stops at the first NUL byte : LastPayloadBytes
 * for binary payloads). */
static inline code_string Amalgame_Messaging_MQTT_LastPayload(AmalgameMQTT* m) {
    if (!m || !m->last_payload) return "";
    return m->last_payload;
}

static inline AmalgameList* Amalgame_Messaging_MQTT_LastPayloadBytes(AmalgameMQTT* m) {
    AmalgameList* xs = AmalgameList_newWithCapacity(m && m->last_len > 0 ? (int) m->last_len : 8);
    if (!m || !m->last_bytes) return xs;
    for (size_t i = 0; i < m->last_len; i++) AmalgameList_add(xs, (void*) (intptr_t) m->last_bytes[i]);
    return xs;
}

static inline code_bool Amalgame_Messaging_MQTT_LastRetain(AmalgameMQTT* m) {
    return (m && m->last_retain) ? 1 : 0;
}

static inline i64 Amalgame_Messaging_MQTT_LastQos(AmalgameMQTT* m) {
    return m ? (i64) m->last_qos : 0;
}

#endif /* AMALGAME_MESSAGING_MQTT_H */

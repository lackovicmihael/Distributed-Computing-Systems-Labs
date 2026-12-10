/*
 * leader_election_template.c — Leader Election exercise template (bully and ring)
 *
 * (Predložak je izmijenjen samo na dva mjesta:
 *   1) umjesto praznog leader_election_thread() ubačena je implementacija algoritma,
 *   2) u REPL su dodane naredbe "elect" i "msgs".)
 *
 * Build:  gcc -O2 -Wall -o leader_election_template leader_election_template.c -pthread -lreadline
 *
 * Run:  ./leader_election_template <self_id> <self_ip> <hb_port> <gossip_port> <election_port>
 *                                [<bootstrap_ip> <bootstrap_gossip_port>] ...
 *
 * Example (first node needs no bootstrap peer; node N uses ports 50N1-50N3):
 *        ./leader_election_template 1 127.0.0.1 5011 5012 5013
 *        ./leader_election_template 2 127.0.0.1 5021 5022 5023 127.0.0.1 5012
 *        ./leader_election_template 3 127.0.0.1 5031 5032 5033 127.0.0.1 5012
 *
 * Use ports >= 1024: lower ports are privileged on Linux and bind() fails  with "Permission denied" unless run as root.
 *
 * REPL commands:
 *   help                       list available commands
 *   info                       print info about this node (self)
 *   nodes                      print all nodes known to this node
 *   leader                     print current leader
 *   hello <ip> <gossip_port>   send HELLO to a bootstrap peer
 *   elect                      (added) manually start an election from this node
 *   msgs                       (added) print number of election messages sent so far
 *   quit                       exit
 *
 * Failure simulation is NOT in this code on purpose — run the cluster under IMUNES to kill nodes / partition the network.
 *
 * Gossip: new information (new nodes AND ip/port changes of existing
 * nodes) is broadcast to all known alive nodes exactly once, so the
 * gossip terminates.  A node moved to another machine propagates its
 * new ip/ports to the pool when it sends HELLO (startup) — any node
 * learning of the change re-broadcasts it.  When a node marked dead is
 * heard from again (e.g. a healed partition), we send it a HELLO so both
 * sides exchange node lists and learn nodes that joined meanwhile.
 *
 * Liveness: last_seen / dead are refreshed only by direct contact
 * (PING, PONG, HELLO from that node), never by second-hand NODE gossip.
 *
 * Wire protocols (text based, one line per message):
 *   UDP heartbeat port : "PING <id>",  "PONG <id>"
 *   TCP gossip port    : "HELLO <id> <ip> <hb_port> <gossip_port> <election_port>"
 *                        (followed by the sender's alive nodes as NODE lines;
 *                         the reply is the receiver's alive nodes as NODE lines)
 *                        "NODE  <id> <ip> <hb_port> <gossip_port> <election_port>"
 *                        "LEADER <id>"  (last line of a HELLO reply; only sent
 *                                        if the replying node knows a leader)
 *   TCP election port  : protocol implemented as exercise
 */

#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <time.h>
#include <unistd.h>
#include <errno.h>
#include <fcntl.h>
#include <poll.h>
#include <stdint.h>
#include <sys/socket.h>
#include <netinet/in.h>
#include <arpa/inet.h>
#include <readline/history.h>
#include <readline/readline.h>
#include <pthread.h>
#include <signal.h>

/* ---- tuning knobs (students may adjust) ---- */
#define MAX_NODES      20
#define BUF            2048
#define PING_AFTER_MS  3000   /* ping a silent node once this much silence has passed */
#define DEAD_AFTER_MS  8000   /* mark a silent node dead once this much silence has passed */
#define SCAN_PERIOD_MS 1000   /* how often the heartbeat thread scans the node list */

typedef struct {
    int id;
    char ip[INET_ADDRSTRLEN];
    int hb_port;        /* heartbeat (UDP) port */
    int gossip_port;    /* gossip/HELLO (TCP) port */
    int election_port;  /* leader election port (students) */
    int64_t last_seen;  /* last time we heard from this node (ms) */
    int64_t last_ping;  /* last time we sent a PING to this node (ms) */
    int dead;           /* 1 if this node is marked dead */
} Node;

static Node nodes[MAX_NODES];
static int node_count = 0;
static pthread_mutex_t nodes_lock;

static int self_id;
static char self_ip[INET_ADDRSTRLEN];
static int self_hb_port, self_gossip_port, self_election_port;

static int heartbeat_sock = -1;   /* UDP socket (bound in main) */
static int gossip_listener = -1;  /* TCP listener (bound in main) */

static int current_leader = -1;   /* students set this in leader election */
static pthread_mutex_t leader_lock;

static int64_t now_ms(void) {
    struct timespec ts;
    clock_gettime(CLOCK_MONOTONIC, &ts);
    return (int64_t)ts.tv_sec * 1000 + ts.tv_nsec / 1000000;
}

/* Add/refresh a node.  'direct' = 1 if we heard from the node itself
 * (HELLO); 0 for second-hand NODE gossip, which must not refresh
 * last_seen/dead, otherwise gossip would resurrect dead nodes.
 * Returns: 1 = newly learned, 2 = ip/ports changed, 0 = unchanged. */
static int add_node(int id, const char *ip, int hb, int gossip, int election, int direct) {
    int changed = 0, found = 0;
    int64_t now = now_ms();
    char old_ip[INET_ADDRSTRLEN] = { 0 };
    int old_hb = 0, old_g = 0, old_e = 0;
    pthread_mutex_lock(&nodes_lock);
    for (int i = 0; i < node_count; i++) {
        if (nodes[i].id == id) {
            Node *n = &nodes[i];
            found = 1;
            if (direct) {
                if (n->dead) printf("[node %d] node %d is back\n", self_id, id);
                n->last_seen = now;
                n->dead = 0;
            }
            if (strcmp(n->ip, ip) != 0 || n->hb_port != hb
                || n->gossip_port != gossip || n->election_port != election) {
                snprintf(old_ip, sizeof(old_ip), "%s", n->ip);
                old_hb = n->hb_port;
                old_g = n->gossip_port;
                old_e = n->election_port;
                snprintf(n->ip, sizeof(n->ip), "%s", ip);
                n->hb_port = hb;
                n->gossip_port = gossip;
                n->election_port = election;
                changed = 2;
            }
            break;
        }
    }
    if (!found && node_count < MAX_NODES) {
        Node *n = &nodes[node_count++];
        n->id = id;
        snprintf(n->ip, sizeof(n->ip), "%s", ip);
        n->hb_port = hb;
        n->gossip_port = gossip;
        n->election_port = election;
        n->last_seen = now;
        n->last_ping = 0;
        n->dead = 0;
        changed = 1;
    }
    pthread_mutex_unlock(&nodes_lock);
    if (changed == 1) {
        printf("[node %d] learned about node %d (%s:%d:%d)\n",
               self_id, id, ip, hb, gossip);
        fflush(stdout);
    } else if (changed == 2) {
        printf("[node %d] node %d changed: %s:%d:%d:%d (old: %s:%d:%d:%d)\n",
               self_id, id, ip, hb, gossip, election, old_ip, old_hb, old_g, old_e);
        fflush(stdout);
    }
    return changed;
}

/* returns index or -1.  The index stays valid after the lock is released
 * only because nodes are never removed from the array. */
static int find_node(int id) {
    pthread_mutex_lock(&nodes_lock);
    int idx = -1;
    for (int i = 0; i < node_count; i++) if (nodes[i].id == id) { idx = i; break; }
    pthread_mutex_unlock(&nodes_lock);
    return idx;
}

/* ================================================================ */
/* heartbeat sender: PING silent nodes, mark dead ones              */
/* ================================================================ */

static void *heartbeat_sender_thread(void *unused) {
    (void)unused;
    while (1) {
        int64_t now = now_ms();
        Node to_ping[MAX_NODES];
        int to_ping_count = 0;
        pthread_mutex_lock(&nodes_lock);
        for (int i = 0; i < node_count; i++) {
            Node *n = &nodes[i];
            //if (n->id == self_id || n->dead) continue;
            if (n->id == self_id) continue;
            int64_t age = now - n->last_seen;
            if (age > DEAD_AFTER_MS && n->dead == 0) {
                n->dead = 1;
                printf("[node %d] node %d (%s) is dead (%lld ms silent)\n", self_id, n->id, n->ip, (long long)age);
            } else if (age > PING_AFTER_MS && (now - n->last_ping) >= PING_AFTER_MS) {
                n->last_ping = now;
                to_ping[to_ping_count++] = *n;
            }
        }
        pthread_mutex_unlock(&nodes_lock);

        for (int i = 0; i < to_ping_count; i++) {
            printf("[node %d] sending PING to node %d (%s:%d)\n",
                   self_id, to_ping[i].id, to_ping[i].ip, to_ping[i].hb_port);
            /* send PING over UDP */
            struct sockaddr_in addr;
            memset(&addr, 0, sizeof(addr));
            addr.sin_family = AF_INET;
            addr.sin_port = htons((uint16_t)to_ping[i].hb_port);
            inet_pton(AF_INET, to_ping[i].ip, &addr.sin_addr);
            char msg[64];
            int len = snprintf(msg, sizeof(msg), "PING %d", self_id);
            sendto(heartbeat_sock, msg, len, 0, (struct sockaddr *)&addr, sizeof(addr));
        }
        fflush(stdout);
        usleep(SCAN_PERIOD_MS * 1000);
    }
    return NULL;
}

/* ================================================================ */
/* heartbeat receiver: reply to PING with PONG, update last seen    */
/* ================================================================ */

static void send_hello(const char *ip, int gossip_port);
static void broadcast_node(int id);

/* A dead node is back (e.g. partition healed): exchange node lists with it
 * via HELLO, and re-gossip it so nodes that joined while it was away learn
 * about it.  Separate thread so the heartbeat receiver never blocks. */
static void *rejoin_thread(void *arg) {
    Node *n = arg;
    send_hello(n->ip, n->gossip_port);
    broadcast_node(n->id);
    free(n);
    return NULL;
}

static void mark_alive(int from_id) {
    int idx = find_node(from_id);
    if (idx < 0) return;
    pthread_mutex_lock(&nodes_lock);
    int was_dead = nodes[idx].dead;
    nodes[idx].last_seen = now_ms();
    nodes[idx].dead = 0;
    Node copy = nodes[idx];
    pthread_mutex_unlock(&nodes_lock);
    if (was_dead) {
        printf("[node %d] node %d is back\n", self_id, from_id);
        fflush(stdout);
        Node *arg = malloc(sizeof(*arg));
        pthread_t t;
        if (arg) {
            *arg = copy;
            if (pthread_create(&t, NULL, rejoin_thread, arg) == 0) pthread_detach(t);
            else free(arg);
        }
    }
}

static void *heartbeat_receiver_thread(void *unused) {
    (void)unused;
    char buf[BUF];
    struct sockaddr_in from;
    socklen_t fromlen;
    while (1) {
        fromlen = sizeof(from);   /* value-result: reset before every call */
        ssize_t n = recvfrom(heartbeat_sock, buf, sizeof(buf) - 1, 0,
                            (struct sockaddr *)&from, &fromlen);
        if (n < 0) { if (errno != EINTR) usleep(100000); continue; }
        buf[n] = 0;
        int from_id;
        if (sscanf(buf, "PING %d", &from_id) == 1) {
            /* reply with PONG */
            char reply[64];
            int len = snprintf(reply, sizeof(reply), "PONG %d", self_id);
            sendto(heartbeat_sock, reply, len, 0, (struct sockaddr *)&from, fromlen);
            mark_alive(from_id);
        } else if (sscanf(buf, "PONG %d", &from_id) == 1) {
            mark_alive(from_id);
        }
    }
    return NULL;
}

/* ================================================================ */
/* gossip: exchange known node information over TCP                */
/* ================================================================ */

static void broadcast_node(int id);

/* returns 1 if the line was HELLO */
static int process_line(const char *line) {
  int id, hb, gossip, election, is_hello = 0, leader=-1;
  char ip[INET_ADDRSTRLEN];
  if (strncmp(line, "HELLO ", 6) == 0) {
    if (sscanf(line, "HELLO %d %15s %d %d %d", &id, ip, &hb, &gossip, &election) != 5) return 0;
    is_hello = 1;
    printf("[node %d] received HELLO from node %d (%s)\n", self_id, id, ip);
    fflush(stdout);
  } else if (strncmp(line, "NODE ", 5) == 0) {
    if (sscanf(line, "NODE %d %15s %d %d %d", &id, ip, &hb, &gossip, &election) != 5) return 0;
  } else if (strncmp(line, "LEADER ", 7) == 0) {
    if (sscanf(line, "LEADER %d", &leader) != 1 || leader < 0) return 0;
    pthread_mutex_lock(&leader_lock);
    if(current_leader == -1){
      current_leader = leader;
    } else if(current_leader != leader) {
      printf("[node %d] received LEADER %d but we already have a different leader (%d)\n",
             self_id, leader, current_leader);
      fflush(stdout);
    }
    pthread_mutex_unlock(&leader_lock);
    return 0;
  } else {
    return 0;
  }
  if (id == self_id) return is_hello;
  int changed = add_node(id, ip, hb, gossip, election, is_hello);
  if (changed != 0) broadcast_node(id);
  return is_hello;
}

/* gossip broadcast: send node 'id's info to every other known alive node
 * (called only for new info, so gossip terminates) */
static void broadcast_node(int id) {
    pthread_mutex_lock(&nodes_lock);
    Node target;
    Node recps[MAX_NODES];
    int rc = 0, have = 0;
    for (int i = 0; i < node_count; i++) {
        if (nodes[i].id == id) { target = nodes[i]; have = 1; }
        if (nodes[i].id != self_id && !nodes[i].dead) recps[rc++] = nodes[i];
    }
    pthread_mutex_unlock(&nodes_lock);
    if (!have) return;

    char broadcast[256];
    snprintf(broadcast, sizeof(broadcast), "NODE %d %s %d %d %d\n",
             target.id, target.ip, target.hb_port, target.gossip_port, target.election_port);

    for (int i = 0; i < rc; i++) {
        /* send the line on the recipient's gossip port */
        struct sockaddr_in addr;
        memset(&addr, 0, sizeof(addr));
        addr.sin_family = AF_INET;
        addr.sin_port = htons((uint16_t)recps[i].gossip_port);
        if (inet_pton(AF_INET, recps[i].ip, &addr.sin_addr) != 1) continue;
        int s = socket(AF_INET, SOCK_STREAM, 0);
        if (s < 0) continue;

        /* nonblocking connect with 1 s timeout */
        int flags = fcntl(s, F_GETFL, 0);
        fcntl(s, F_SETFL, flags | O_NONBLOCK);
        int conn = connect(s, (struct sockaddr *)&addr, sizeof(addr));
        int ok = 0;
        if (conn == 0) {
            ok = 1;
        } else if (errno == EINPROGRESS) {
            struct pollfd pfd = { s, POLLOUT, 0 };
            if (poll(&pfd, 1, 1000) > 0) {
                int err = 0;
                socklen_t l = sizeof(err);
                getsockopt(s, SOL_SOCKET, SO_ERROR, &err, &l);
                ok = (err == 0);
            }
        }
        if (ok) {
            fcntl(s, F_SETFL, flags);   /* restore blocking mode */
            size_t len = strlen(broadcast), sent = 0;
            while (sent < len) {
                ssize_t n = send(s, broadcast + sent, len - sent, 0);
                if (n <= 0) break;
                sent += (size_t)n;
            }
        }
        fcntl(s, F_SETFL, flags);
        close(s);
    }
}

static void send_hello_reply(int c) {
    char reply[BUF];
    size_t roff = 0;
    pthread_mutex_lock(&nodes_lock);
    for (int i = 0; i < node_count; i++) {
        if (nodes[i].dead) continue;   /* don't advertise dead nodes */
        int len = snprintf(reply + roff, sizeof(reply) - roff,
                           "NODE %d %s %d %d %d\n",
                           nodes[i].id, nodes[i].ip, nodes[i].hb_port,
                           nodes[i].gossip_port, nodes[i].election_port);
        if (len < 0 || (size_t)len >= sizeof(reply) - roff) {
            printf("[node %d] HELLO reply truncated (increase BUF)\n", self_id);
            fflush(stdout);
            break;
        }
        roff += (size_t)len;
    }
    pthread_mutex_unlock(&nodes_lock);

    pthread_mutex_lock(&leader_lock);
    int ldr = current_leader; //pull leader ID to local variable
    pthread_mutex_unlock(&leader_lock);

    if (ldr >= 0) {
        int len = snprintf(reply + roff, sizeof(reply) - roff, "LEADER %d\n", ldr);
        if (len > 0 && (size_t)len < sizeof(reply) - roff) roff += (size_t)len;
    }

    size_t sent = 0;
    while (sent < roff) {
        ssize_t n = send(c, reply + sent, roff - sent, 0);
        if (n <= 0) break;
        sent += (size_t)n;
    }
    shutdown(c, SHUT_WR);
}

static void *gossip_conn_thread(void *arg) {
    int c = (int)(intptr_t)arg;
    struct timeval tv = { 2, 0 };
    setsockopt(c, SOL_SOCKET, SO_RCVTIMEO, &tv, sizeof(tv));
    char buf[BUF];
    ssize_t off = 0;
    for (;;) {
        if ((size_t)off >= sizeof(buf) - 1) break;
        ssize_t n = recv(c, buf + off, sizeof(buf) - 1 - off, 0);
        if (n <= 0) break;
        off += n;
        buf[off] = 0;
        char *nl;
        while ((nl = strchr(buf, '\n')) != NULL) {
            *nl = 0;
            if (strncmp(buf, "HELLO ", 6) == 0) send_hello_reply(c);
            (void)process_line(buf);
            char *rest = nl + 1;
            size_t rem = strlen(rest);
            memmove(buf, rest, rem + 1);
            off = (ssize_t)rem;
        }
    }
    close(c);
    return NULL;
}

static void *gossip_server_thread(void *unused) {
    (void)unused;
    while (1) {
        int c = accept(gossip_listener, NULL, NULL);
        if (c < 0) continue;
        pthread_t t;
        if (pthread_create(&t, NULL, gossip_conn_thread, (void *)(intptr_t)c) == 0)
            pthread_detach(t);
        else
            close(c);
    }
    return NULL;
}

/* ================================================================ */
/* ZAJEDNIČKI DIO ZA OBA ALGORITMA                                  */
/* (logiranje, TCP slanje poruka, pomoćne funkcije, okidač izbora)  */
/* ================================================================ */
#include <stdarg.h>
#include <sys/time.h>

#define STARTUP_GRACE_MS   5000  /* nakon starta čekamo da se čvorovi međusobno nađu */
#define JITTER_MIN_MS      200   /* slučajna odgoda prije automatskog pokretanja izbora */
#define JITTER_MAX_MS      1200
#define COOLDOWN_MS        3000  /* nakon završetka izbora ne pokrećemo novi odmah */
#define CONNECT_TIMEOUT_MS 1000

static volatile int force_election = 0;  /* REPL naredba "elect" postavlja na 1 */
static volatile int msg_count = 0;       /* broj poslanih poruka izbora (samo ELECTION/OK/COORDINATOR) */
static int election_listener = -1;       /* TCP utičnica na election_port */
static int64_t last_activity = 0;        /* zadnja aktivnost izbora (monotoni sat, ms) */
static int64_t pending_at = 0;           /* kad zakazani automatski izbor treba krenuti (0 = nema) */

/* Zidni sat u ms: isti na svim čvorovima koji dijele računalo (lokalno / IMUNES), pa se logovi mogu spojiti. */
static int64_t wall_ms(void) {
    struct timespec ts;
    clock_gettime(CLOCK_REALTIME, &ts);
    return (int64_t)ts.tv_sec * 1000 + ts.tv_nsec / 1000000;
}

/* Jedinstveni format loga:  [node 3] t=1733650000123 SEND ELECTION -> 5 */
static void elog(const char *fmt, ...) {
    char buf[512];
    va_list ap;
    va_start(ap, fmt);
    vsnprintf(buf, sizeof(buf), fmt, ap);
    va_end(ap);
    printf("[node %d] t=%lld %s\n", self_id, (long long)wall_ms(), buf);
    fflush(stdout);   /* više niti ispisuje istovremeno */
}

static int get_leader(void) {
    pthread_mutex_lock(&leader_lock);
    int l = current_leader;
    pthread_mutex_unlock(&leader_lock);
    return l;
}

static void set_leader(int l) {
    pthread_mutex_lock(&leader_lock);
    current_leader = l;
    pthread_mutex_unlock(&leader_lock);
}

/* TCP connect s vremenskim ograničenjem; vraća utičnicu ili -1 */
static int tcp_connect_timeout(const char *ip, int port, int timeout_ms) {
    struct sockaddr_in addr;
    memset(&addr, 0, sizeof(addr));
    addr.sin_family = AF_INET;
    addr.sin_port = htons((uint16_t)port);
    if (inet_pton(AF_INET, ip, &addr.sin_addr) != 1) return -1;
    int s = socket(AF_INET, SOCK_STREAM, 0);
    if (s < 0) return -1;
    int flags = fcntl(s, F_GETFL, 0);
    fcntl(s, F_SETFL, flags | O_NONBLOCK);
    int ok = (connect(s, (struct sockaddr *)&addr, sizeof(addr)) == 0);
    if (!ok && errno == EINPROGRESS) {
        struct pollfd pfd = { s, POLLOUT, 0 };
        if (poll(&pfd, 1, timeout_ms) > 0) {
            int err = 0;
            socklen_t l = sizeof(err);
            getsockopt(s, SOL_SOCKET, SO_ERROR, &err, &l);
            ok = (err == 0);
        }
    }
    if (!ok) { close(s); return -1; }
    fcntl(s, F_SETFL, flags);   /* vrati blokirajući način */
    return s;
}

/* Pošalji jednu liniju (završava s '\n') čvoru to_id na njegov election_port.
 * Vraća 1 ako je isporučeno (to se broji u msg_count), 0 ako čvor nije dostupan. */
static int election_send(int to_id, const char *type, const char *line) {
    int idx = find_node(to_id);
    if (idx < 0) return 0;
    pthread_mutex_lock(&nodes_lock);
    Node n = nodes[idx];
    pthread_mutex_unlock(&nodes_lock);

    int s = tcp_connect_timeout(n.ip, n.election_port, CONNECT_TIMEOUT_MS);
    if (s < 0) {
        elog("SEND_FAIL %s -> %d", type, to_id);   /* ne broji se kao poslana poruka */
        return 0;
    }
    msg_count++;
    elog("SEND %s -> %d", type, to_id);
    /* umjetno kašnjenje po poruci: SEND_DELAY_MS=300 ./bully ...  (zadano 0) */
    static int delay_ms = -1;
    if (delay_ms < 0) { const char *e = getenv("SEND_DELAY_MS"); delay_ms = e ? atoi(e) : 0; }
    if (delay_ms > 0) usleep(delay_ms * 1000);
    size_t len = strlen(line), sent = 0;
    while (sent < len) {
        ssize_t k = send(s, line + sent, len - sent, 0);
        if (k <= 0) break;
        sent += (size_t)k;
    }
    close(s);
    return 1;
}

/* Pročitaj jednu liniju s utičnice (max 1 s čekanja). Vraća 1 ako je nešto pročitano. */
static int read_line(int c, char *buf, size_t size) {
    struct timeval tv = { 1, 0 };
    setsockopt(c, SOL_SOCKET, SO_RCVTIMEO, &tv, sizeof(tv));
    size_t off = 0;
    buf[0] = 0;
    while (off < size - 1) {
        ssize_t n = recv(c, buf + off, size - 1 - off, 0);
        if (n <= 0) break;
        off += (size_t)n;
        buf[off] = 0;
        if (strchr(buf, '\n')) break;
    }
    char *nl = strpbrk(buf, "\r\n");
    if (nl) *nl = 0;
    return buf[0] != 0;
}

static int open_election_listener(void) {
    int s = socket(AF_INET, SOCK_STREAM, 0);
    if (s < 0) return -1;
    int opt = 1;
    setsockopt(s, SOL_SOCKET, SO_REUSEADDR, &opt, sizeof(opt));
    struct sockaddr_in a;
    memset(&a, 0, sizeof(a));
    a.sin_family = AF_INET;
    a.sin_port = htons((uint16_t)self_election_port);
    a.sin_addr.s_addr = INADDR_ANY;
    if (bind(s, (struct sockaddr *)&a, sizeof(a)) < 0 || listen(s, 32) < 0) {
        close(s);
        return -1;
    }
    return s;
}

/* ID-ovi živih čvorova (osim sebe), uzlazno. only_higher=1 -> samo oni s ID > self_id */
static int get_alive_ids(int *out, int only_higher) {
    int n = 0;
    pthread_mutex_lock(&nodes_lock);
    for (int i = 0; i < node_count; i++) {
        if (nodes[i].id == self_id || nodes[i].dead) continue;
        if (only_higher && nodes[i].id < self_id) continue;
        out[n++] = nodes[i].id;
    }
    pthread_mutex_unlock(&nodes_lock);
    for (int i = 1; i < n; i++) {            /* insertion sort */
        int v = out[i], j = i - 1;
        while (j >= 0 && out[j] > v) { out[j + 1] = out[j]; j--; }
        out[j + 1] = v;
    }
    return n;
}

static int node_is_alive(int id) {
    if (id == self_id) return 1;
    int alive = 0;
    pthread_mutex_lock(&nodes_lock);
    for (int i = 0; i < node_count; i++)
        if (nodes[i].id == id) { alive = !nodes[i].dead; break; }
    pthread_mutex_unlock(&nodes_lock);
    return alive;
}

static int highest_alive_id(void) {
    int best = self_id;
    pthread_mutex_lock(&nodes_lock);
    for (int i = 0; i < node_count; i++)
        if (!nodes[i].dead && nodes[i].id > best) best = nodes[i].id;
    pthread_mutex_unlock(&nodes_lock);
    return best;
}

static int alive_count(void) {
    int c = 0;
    pthread_mutex_lock(&nodes_lock);
    for (int i = 0; i < node_count; i++)
        if (nodes[i].id == self_id || !nodes[i].dead) c++;
    pthread_mutex_unlock(&nodes_lock);
    return c;
}

/* Treba li ovaj čvor pokrenuti izbor?
 *  - vođa nepoznat (a postoji barem još jedan živ čvor)
 *  - vođa je označen mrtvim (Scenario A, C, E)
 *  - živ je čvor s ID-jem većim od vođe (Scenario B: najveći se vratio; Scenario F: partija spojena) */
static int need_election(void) {
    int ldr = get_leader();
    if (ldr < 0) return alive_count() >= 2;
    if (!node_is_alive(ldr)) return 1;
    if (highest_alive_id() > ldr) return 1;
    return 0;
}

/* Poziva se samo dok je čvor u stanju IDLE. Vraća 1 ako izbor treba pokrenuti sada. */
static int check_start_trigger(int64_t thread_start, const char **reason) {
    int64_t now = now_ms();
    if (force_election) {                    /* ručno: odmah, bez odgode */
        force_election = 0;
        pending_at = 0;
        *reason = "manual";
        return 1;
    }
    if (pending_at) {                        /* zakazani izbor: provjeri još jednom prije starta */
        if (now >= pending_at) {
            pending_at = 0;
            if (need_election()) { *reason = "auto"; return 1; }
        }
        return 0;
    }
    if (now - thread_start < STARTUP_GRACE_MS) return 0;
    if (now - last_activity < COOLDOWN_MS) return 0;
    if (need_election())                     /* slučajna odgoda da svi ne krenu istovremeno */
        pending_at = now + JITTER_MIN_MS + rand() % (JITTER_MAX_MS - JITTER_MIN_MS + 1);
    return 0;
}


/* ================================================================ */
/* RING ALGORITAM                                                   */
/* Poruke (TCP, election_port):                                     */
/*   "ELECTION <initiator> <id1,id2,...>"   (lista se puni)          */
/*   "COORDINATOR <initiator> <leader> <hops>"                       */
/* ================================================================ */

#define RING_TIMEOUT_MS 6000   /* koliko initiator čeka da se poruka vrati */

enum { R_IDLE, R_WAIT_ELECTION, R_WAIT_COORD };
static int r_state = R_IDLE;
static int64_t r_deadline = 0;

/* Živi čvorovi u redoslijedu prstena počevši od mog nasljednika:
 * prvo veći ID-jevi uzlazno, pa manji uzlazno (kružni prsten po ID-jevima). */
static int ring_candidates(int *out) {
    int ids[MAX_NODES], n = get_alive_ids(ids, 0), k = 0;
    for (int i = 0; i < n; i++) if (ids[i] > self_id) out[k++] = ids[i];
    for (int i = 0; i < n; i++) if (ids[i] < self_id) out[k++] = ids[i];
    return k;
}

/* Pošalji poruku prvom dostupnom nasljedniku. Vraća ID primatelja ili -1 ako nema nikoga. */
static int ring_forward(const char *type, const char *line) {
    int cand[MAX_NODES];
    int n = ring_candidates(cand);
    for (int i = 0; i < n; i++)
        if (election_send(cand[i], type, line)) return cand[i];
    return -1;
}

static int known_nodes(void) {
    pthread_mutex_lock(&nodes_lock);
    int n = node_count;
    pthread_mutex_unlock(&nodes_lock);
    return n;
}

static void ring_start(const char *reason) {
    char line[BUF];
    pending_at = 0;
    elog("ELECTION_START reason=%s", reason);
    snprintf(line, sizeof(line), "ELECTION %d %d\n", self_id, self_id);
    if (ring_forward("ELECTION", line) < 0) {          /* sam sam u prstenu */
        set_leader(self_id);
        r_state = R_IDLE;
        last_activity = now_ms();
        elog("ELECTION_END leader=%d msgs=%d", self_id, msg_count);
    } else {
        r_state = R_WAIT_ELECTION;
        r_deadline = now_ms() + RING_TIMEOUT_MS;
    }
}

static void ring_handle(const char *line) {
    int init, ldr, hops;
    char list[256];
    last_activity = now_ms();

    if (sscanf(line, "ELECTION %d %255s", &init, list) == 2) {
        int ids[MAX_NODES], n = 0;
        char tmp[256];
        snprintf(tmp, sizeof(tmp), "%s", list);
        for (char *tok = strtok(tmp, ","); tok && n < MAX_NODES; tok = strtok(NULL, ","))
            ids[n++] = atoi(tok);
        elog("RECV ELECTION <- initiator %d, list=%s", init, list);

        if (init == self_id) {
            /* poruka se vratila initiatoru: vođa = najveći ID u listi */
            if (r_state != R_WAIT_ELECTION || n == 0) { elog("ignoring stale ELECTION"); return; }
            int best = ids[0];
            for (int i = 1; i < n; i++) if (ids[i] > best) best = ids[i];
            set_leader(best);
            elog("ELECTION_END leader=%d msgs=%d", best, msg_count);
            printf("[node %d] acknowledges leader %d\n", self_id, best);
            fflush(stdout);
            char out[BUF];
            snprintf(out, sizeof(out), "COORDINATOR %d %d 0\n", self_id, best);
            if (ring_forward("COORDINATOR", out) < 0) r_state = R_IDLE;
            else { r_state = R_WAIT_COORD; r_deadline = now_ms() + RING_TIMEOUT_MS; }
            return;
        }
        for (int i = 0; i < n; i++) {
            if (ids[i] == self_id) {           /* druga runda: initiator je nestao -> odbaci */
                elog("DROP ELECTION (already in list, initiator %d is gone)", init);
                if (r_state == R_IDLE) ring_start("initiator lost");
                return;
            }
        }
        elog("ELECTION_START reason=received");
        char out[BUF];
        snprintf(out, sizeof(out), "ELECTION %d %s,%d\n", init, list, self_id);   /* dodaj svoj ID */
        ring_forward("ELECTION", out);

    } else if (sscanf(line, "COORDINATOR %d %d %d", &init, &ldr, &hops) == 3) {
        elog("RECV COORDINATOR <- initiator %d, leader=%d, hops=%d", init, ldr, hops);
        if (init == self_id) {                 /* krug završen */
            if (r_state == R_WAIT_COORD) elog("COORDINATOR completed the ring");
            r_state = R_IDLE;
            return;
        }
        if (hops >= known_nodes()) { elog("DROP COORDINATOR (TTL)"); return; }
        set_leader(ldr);
        r_state = R_IDLE;                      /* otkazujem vlastito čekanje */
        elog("ELECTION_END leader=%d msgs=%d", ldr, msg_count);
        printf("[node %d] acknowledges leader %d\n", self_id, ldr);
        fflush(stdout);
        char out[BUF];
        snprintf(out, sizeof(out), "COORDINATOR %d %d %d\n", init, ldr, hops + 1);
        ring_forward("COORDINATOR", out);
    }
}

static void *leader_election_thread(void *unused) {
    (void)unused;
    int64_t t_start = now_ms();
    srand((unsigned)(self_id * 7919u + (unsigned)wall_ms()));
    election_listener = open_election_listener();
    if (election_listener < 0) {
        elog("cannot open election port %d: %s", self_election_port, strerror(errno));
        return NULL;
    }
    elog("RING election thread started (election port %d)", self_election_port);
    {   /* dijagnostika kao u uputi: "Process X successor is Y" */
        int cand[MAX_NODES];
        if (ring_candidates(cand) > 0) printf("[node %d] successor is %d\n", self_id, cand[0]);
    }

    for (;;) {
        struct pollfd pfd = { election_listener, POLLIN, 0 };
        if (poll(&pfd, 1, 100) > 0) {
            int c = accept(election_listener, NULL, NULL);
            if (c >= 0) {
                char line[BUF];
                int got = read_line(c, line, sizeof(line));
                close(c);
                if (got) ring_handle(line);
            }
        }
        int64_t now = now_ms();
        if ((r_state == R_WAIT_ELECTION || r_state == R_WAIT_COORD) && now >= r_deadline) {
            elog("ring message lost (timeout) -> restarting election");
            r_state = R_IDLE;
            ring_start("ring timeout");
        } else if (r_state == R_IDLE) {
            const char *why;
            if (check_start_trigger(t_start, &why)) ring_start(why);
        }
    }
    return NULL;
}


/* ================================================================ */
/* HELLO to a bootstrap peer (startup and REPL command)             */
/* ================================================================ */

static void send_hello(const char *ip, int gossip_port) {
    struct sockaddr_in addr;
    memset(&addr, 0, sizeof(addr));
    addr.sin_family = AF_INET;
    addr.sin_port = htons((uint16_t)gossip_port);
    if (inet_pton(AF_INET, ip, &addr.sin_addr) != 1) {
        printf("[node %d] bad bootstrap IP %s\n", self_id, ip);
        fflush(stdout);
        return;
    }
    printf("[node %d] sending HELLO to %s:%d\n", self_id, ip, gossip_port);
    fflush(stdout);
    int s = socket(AF_INET, SOCK_STREAM, 0);
    if (s < 0) return;

    /* nonblocking connect with 2 s timeout */
    int flags = fcntl(s, F_GETFL, 0);
    fcntl(s, F_SETFL, flags | O_NONBLOCK);
    int conn = connect(s, (struct sockaddr *)&addr, sizeof(addr));
    int ok = (conn == 0);
    if (!ok && errno == EINPROGRESS) {
        struct pollfd pfd = { s, POLLOUT, 0 };
        if (poll(&pfd, 1, 2000) > 0) {
            int err = 0;
            socklen_t l = sizeof(err);
            getsockopt(s, SOL_SOCKET, SO_ERROR, &err, &l);
            ok = (err == 0);
        }
    }
    if (!ok) { fcntl(s, F_SETFL, flags); close(s); return; }
    fcntl(s, F_SETFL, flags);

    /* HELLO, followed by our alive node list so the exchange is two-way */
    char msg[BUF];
    int len = snprintf(msg, sizeof(msg), "HELLO %d %s %d %d %d\n",
                       self_id, self_ip, self_hb_port, self_gossip_port, self_election_port);
    pthread_mutex_lock(&nodes_lock);
    for (int i = 0; i < node_count; i++) {
        if (nodes[i].id == self_id || nodes[i].dead) continue;
        int l = snprintf(msg + len, sizeof(msg) - len, "NODE %d %s %d %d %d\n",
                         nodes[i].id, nodes[i].ip, nodes[i].hb_port,
                         nodes[i].gossip_port, nodes[i].election_port);
        if (l < 0 || (size_t)l >= sizeof(msg) - len) break;
        len += l;
    }
    pthread_mutex_unlock(&nodes_lock);
    size_t sent = 0;
    while (sent < (size_t)len) {
        ssize_t n = send(s, msg + sent, len - sent, 0);
        if (n <= 0) break;
        sent += (size_t)n;
    }

    /* read reply (node list) then process it */
    struct timeval tv = { 2, 0 };
    setsockopt(s, SOL_SOCKET, SO_RCVTIMEO, &tv, sizeof(tv));
    char buf[BUF];
    ssize_t off = 0;
    for (;;) {
        ssize_t n = recv(s, buf + off, sizeof(buf) - 1 - off, 0);
        if (n <= 0) break;
        off += n;
        if ((size_t)off >= sizeof(buf) - 1) break;
    }
    close(s);
    if (off <= 0) return;
    buf[off] = 0;
    size_t start = 0;
    for (ssize_t j = 0; j < off; j++) {
        if (buf[j] == '\n') { buf[j] = 0; (void)process_line(buf + start); start = (size_t)j + 1; }
    }
    if (start < (size_t)off) (void)process_line(buf + start);
}

/* ================================================================ */

int main(int argc, char **argv) {
    if (argc < 6 || (argc - 6) % 2 != 0) {
        fprintf(stderr,
                "Usage: %s <self_id> <self_ip> <hb_port> <gossip_port> <election_port>\n"
                "             [<bootstrap_ip> <bootstrap_gossip_port>] ...\n",
                argv[0]);
        exit(1);
    }
    self_id = atoi(argv[1]);
    snprintf(self_ip, sizeof(self_ip), "%s", argv[2]);
    self_hb_port = atoi(argv[3]);
    self_gossip_port = atoi(argv[4]);
    self_election_port = atoi(argv[5]);

    pthread_mutex_init(&nodes_lock, NULL);
    pthread_mutex_init(&leader_lock, NULL);

    /* a peer closing a TCP connection early must not kill us on send() */
    signal(SIGPIPE, SIG_IGN);

    heartbeat_sock = socket(AF_INET, SOCK_DGRAM, 0);
    if (heartbeat_sock < 0) { perror("socket"); return 1; }
    struct sockaddr_in local;
    memset(&local, 0, sizeof(local));
    local.sin_family = AF_INET;
    local.sin_port = htons((uint16_t)self_hb_port);
    local.sin_addr.s_addr = INADDR_ANY;
    if (bind(heartbeat_sock, (struct sockaddr *)&local, sizeof(local)) < 0) {
        fprintf(stderr, "cannot bind heartbeat port %d: %s\n", self_hb_port, strerror(errno));
        return 1;
    }

    /* start gossip server (inline) */
    gossip_listener = socket(AF_INET, SOCK_STREAM, 0);
    if (gossip_listener < 0) { perror("socket"); return 1; }
    int opt = 1;
    setsockopt(gossip_listener, SOL_SOCKET, SO_REUSEADDR, &opt, sizeof(opt));
    struct sockaddr_in gossip_addr;
    memset(&gossip_addr, 0, sizeof(gossip_addr));
    gossip_addr.sin_family = AF_INET;
    gossip_addr.sin_port = htons((uint16_t)self_gossip_port);
    gossip_addr.sin_addr.s_addr = INADDR_ANY;
    if (bind(gossip_listener, (struct sockaddr *)&gossip_addr, sizeof(gossip_addr)) < 0) {
        fprintf(stderr, "cannot bind gossip port %d: %s\n", self_gossip_port, strerror(errno));
        return 1;
    }
    if (listen(gossip_listener, 16) < 0) {
        fprintf(stderr, "cannot listen on gossip port %d: %s\n", self_gossip_port, strerror(errno));
        return 1;
    }

    add_node(self_id, self_ip, self_hb_port, self_gossip_port, self_election_port, 1);

    pthread_t t_send, t_recv, t_gossip, t_elect;
    pthread_create(&t_send,   NULL, heartbeat_sender_thread, NULL);
    pthread_create(&t_recv,   NULL, heartbeat_receiver_thread, NULL);
    pthread_create(&t_gossip, NULL, gossip_server_thread, NULL);
    pthread_create(&t_elect,  NULL, leader_election_thread, NULL);

    /* send HELLO to all bootstrap peers given on the command line */
    for (int i = 6; i < argc; i += 2)
        send_hello(argv[i], atoi(argv[i + 1]));

    printf("\n[node %d] ready. Type 'help' for available commands.\n", self_id);
    fflush(stdout);

    using_history();
    stifle_history(200);
    char prompt[64];
    snprintf(prompt, sizeof(prompt), "[node %d]> ", self_id);
    while (1) {
        char *line = readline(prompt);
        if (line == NULL) break;             /* Ctrl-D (EOF); Ctrl-C kills via SIGINT */
        if (line[0] == '\0') { free(line); continue; }
        add_history(line);

        int quit = 0;
        char cmd[64] = {0}, ip[INET_ADDRSTRLEN] = {0};
        int port = 0;
        int nfields = sscanf(line, "%63s %15s %d", cmd, ip, &port);

        pthread_mutex_lock(&leader_lock);
        int ldr = current_leader;
        pthread_mutex_unlock(&leader_lock);

        if (strcmp(cmd, "help") == 0) {
            printf("commands: help | info | nodes | leader | hello <ip> <gossip_port> | elect | msgs | quit\n");
        } else if (strcmp(cmd, "info") == 0) {
            printf("[node %d]\n", self_id);
            printf("  id:   %d\n", self_id);
            printf("  ip:   %s\n", self_ip);
            printf("  heartbeat port (UDP): %d\n", self_hb_port);
            printf("  gossip port (TCP):    %d\n", self_gossip_port);
            printf("  election port (TCP):  %d\n", self_election_port);
            printf("  current leader: ");
            if (ldr < 0) printf("unknown yet\n");
            else printf("node %d\n", ldr);
        } else if (strcmp(cmd, "nodes") == 0) {
            int64_t now = now_ms();
            pthread_mutex_lock(&nodes_lock);
            printf("[node %d] pool members (%d known):\n", self_id, node_count);
            for (int i = 0; i < node_count; i++) {
                Node *n = &nodes[i];
                printf("  %s node %-3d %-15s hb=%d gossip=%d election=%d age=%lld ms dead=%d\n",
                       (n->id == self_id) ? "*" : " ",
                       n->id, n->ip, n->hb_port, n->gossip_port, n->election_port,
                       (long long)(now - n->last_seen), n->dead);
            }
            pthread_mutex_unlock(&nodes_lock);
        } else if (strcmp(cmd, "leader") == 0) {
            if (ldr < 0)
                printf("[node %d] current leader: unknown yet\n", self_id);
            else
                printf("[node %d] current leader: node %d\n", self_id, ldr);
        } else if (strcmp(cmd, "hello") == 0) {
            if (nfields < 3) {
                printf("usage: hello <ip> <gossip_port>\n");
            } else {
                send_hello(ip, port);
            }
        } else if (strcmp(cmd, "elect") == 0) {          /* ADDED */
            force_election = 1;
            printf("[node %d] election requested\n", self_id);
        } else if (strcmp(cmd, "msgs") == 0) {            /* ADDED */
            printf("[node %d] election messages sent so far: %d\n", self_id, msg_count);
        } else if (strcmp(cmd, "quit") == 0 || strcmp(cmd, "exit") == 0) {
            quit = 1;
        } else {
            printf("unknown command: %s (type 'help')\n", cmd);
        }
        fflush(stdout);
        free(line);
        if (quit) break;
    }
    return 0;
}

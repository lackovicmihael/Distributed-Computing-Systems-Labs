// server.c - Lamport server
// Jedan Lamportov sat L za cijeli server; svaki klijent ima svoju nit.
// Build: gcc -Wall -o server server.c -pthread
// Run:   ./server <port> [offset_ms]

#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <stdint.h>
#include <stdarg.h>
#include <errno.h>
#include <pthread.h>
#include <unistd.h>
#include <arpa/inet.h>
#include <netinet/in.h>
#include <sys/socket.h>
#include <sys/types.h>
#include <time.h>

// Lamportov sat servera. Dijele ga sve niti, pa ga štitimo mutexom.
static int L = 0;
static pthread_mutex_t lamport_mutex = PTHREAD_MUTEX_INITIALIZER;

// Slanje: L = L + 1, vrati L.
// Mutex je potreban jer L = L + 1 nije atomarno (čita, računa, upisuje).
static int on_send() {
  pthread_mutex_lock(&lamport_mutex);
  L = L + 1;
  int v = L;                       // kopija prije otključavanja
  pthread_mutex_unlock(&lamport_mutex);
  return v;
}

// Primanje: L = max(L, L_msg) + 1, vrati L.
static int on_receive(int L_msg) {
  pthread_mutex_lock(&lamport_mutex);
  L = (L > L_msg ? L : L_msg) + 1;
  int v = L;
  pthread_mutex_unlock(&lamport_mutex);
  return v;
}

// Lokalni događaj: L = L + 1, vrati L.
static int on_local() {
  pthread_mutex_lock(&lamport_mutex);
  L = L + 1;
  int v = L;
  pthread_mutex_unlock(&lamport_mutex);
  return v;
}

// Čitanje sata pod mutexom (samo za ispis).
static int get_lamport() {
  pthread_mutex_lock(&lamport_mutex);
  int v = L;
  pthread_mutex_unlock(&lamport_mutex);
  return v;
}

// rand() nije thread-safe, pa ga zaključavamo zasebnim mutexom.
static pthread_mutex_t rand_mutex = PTHREAD_MUTEX_INITIALIZER;
static int draw_local_count() {
  pthread_mutex_lock(&rand_mutex);
  int n = rand() % 4;              // 0..3
  pthread_mutex_unlock(&rand_mutex);
  return n;
}

// Simulira 0..3 lokalna događaja (svaki povećava L).
static int simulate_local_events() {
  int n = draw_local_count();
  for (int i = 0; i < n; i++) on_local();
  return n;
}

// Simulirani zidni sat: stvarno vrijeme u ms + offset.
long offset_ms = 0;
static long wall_ms() {
  struct timespec ts;
  clock_gettime(CLOCK_REALTIME, &ts);
  return ts.tv_sec * 1000L + ts.tv_nsec / 1000000L + offset_ms;
}

// ---- Socket pomoćne funkcije (profesorove, ne mijenjamo) ----
// TCP je tok bajtova, pa petlje osiguravaju da se prenese cijela poruka.
static int send_all(int fd, const void* buf, size_t len) {
  const char* p = (const char*)buf;
  while (len > 0) {
    ssize_t n = send(fd, p, len, 0);
    if (n <= 0) return -1;
    p += n;
    len -= (size_t)n;
  }
  return 0;
}

static int recv_all(int fd, void* buf, size_t len) {
  char* p = (char*)buf;
  while (len > 0) {
    ssize_t n = recv(fd, p, len, 0);
    if (n <= 0) return -1;         // greška ili je druga strana zatvorila vezu
    p += n;
    len -= (size_t)n;
  }
  return 0;
}

// Poruka = dva cijela broja {seq, lamport}; htonl/ntohl = mrežni poredak bajtova.
static int send_msg(int fd, int seq, int lamport) {
  int32_t payload[2] = { (int32_t)htonl((uint32_t)seq),
                         (int32_t)htonl((uint32_t)lamport) };
  return send_all(fd, payload, sizeof payload);
}

static int recv_msg(int fd, int* seq, int* lamport) {
  int32_t payload[2];
  if (recv_all(fd, payload, sizeof payload) < 0) return -1;
  *seq     = (int32_t)ntohl((uint32_t)payload[0]);
  *lamport = (int32_t)ntohl((uint32_t)payload[1]);
  return 0;
}

typedef struct {
  int fd;
  int id;
} ClientConn;

// Nit za jednog klijenta.
static void* client_handler(void* arg) {
  ClientConn* conn = (ClientConn*)arg;
  int fd = conn->fd;
  printf("[S] Client #%d connected\n", fd);

  while (1) {
    int seq, L_in;
    if (recv_msg(fd, &seq, &L_in) < 0) {       // čekaj poruku klijenta
      printf("[S] Client #%d: connection closed unexpectedly\n", fd);
      break;
    }
    if (seq == -1) {                           // signal kraja
      printf("[S] Client #%d: end signal received\n", fd);
      break;
    }

    // 1) PRIMANJE poruke: L = max(L, L_in) + 1
    int L_after = on_receive(L_in);

    // 2) Lokalni događaji (obrada poruke)
    int n_local = simulate_local_events();
    if (n_local > 0)
      printf("[S, %ld] Client #%d: %d local event(s), L=%d\n", wall_ms(), fd, n_local, get_lamport());

    // 3) SLANJE potvrde: ack je događaj slanja, pa L++ pa priloži
    int L_out = on_send();
    printf("[S, %ld] Client #%d: received seq=%d L_in=%d L_after=%d; sent ack L=%d\n", wall_ms(), fd, seq, L_in, L_after, L_out);

    if (send_msg(fd, seq, L_out) < 0) {
      printf("[S, %ld] Client #%d: failed to send ack for seq=%d\n", wall_ms(), fd, seq);
      break;
    }
  }

  printf("[S] Client #%d: closing\n", fd);
  close(fd);
  free(conn);
  return NULL;
}

int main(int argc, char** argv) {
  if (argc < 2 || argc > 3) {
    fprintf(stderr, "Usage: %s <port> [offset_ms]\n", argv[0]);
    return 1;
  }
  offset_ms = (argc == 3) ? atoi(argv[2]) : 0;   // offset zidnog sata servera

  srand((unsigned int)time(NULL));
  int port = atoi(argv[1]);

  int listen_fd = socket(AF_INET, SOCK_STREAM, 0);
  if (listen_fd < 0) { perror("socket"); return 1; }

  int yes = 1;
  setsockopt(listen_fd, SOL_SOCKET, SO_REUSEADDR, &yes, sizeof yes);

  struct sockaddr_in addr;
  memset(&addr, 0, sizeof addr);
  addr.sin_family = AF_INET;
  addr.sin_addr.s_addr = htonl(INADDR_ANY);
  addr.sin_port = htons((uint16_t)port);

  if (bind(listen_fd, (struct sockaddr*)&addr, sizeof addr) < 0) {
    perror("bind");
    close(listen_fd);
    return 1;
  }
  if (listen(listen_fd, 16) < 0) {
    perror("listen");
    close(listen_fd);
    return 1;
  }

  printf("[S] Listening on port %d...\n", port);

  // Za svakog klijenta nova nit.
  for (;;) {
    int fd = accept(listen_fd, NULL, NULL);
    if (fd < 0) {
      if (errno == EINTR) continue;
      perror("accept");
      usleep(100 * 1000);
      continue;
    }

    ClientConn* conn = (ClientConn*)malloc(sizeof *conn);
    if (!conn) {
      perror("malloc");
      close(fd);
      continue;
    }
    conn->fd = fd;

    pthread_t tid;
    if (pthread_create(&tid, NULL, client_handler, conn) != 0) {
      perror("pthread_create");
      close(fd);
      free(conn);
      continue;
    }
    pthread_detach(tid);
  }
}
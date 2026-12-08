// client.c - Lamport klijent
// Šalje num poruka, za svaku čeka potvrdu, na kraju šalje signal kraja.
// Build: gcc -Wall -o client client.c
// Run:   ./client <server_ip> <server_port> [offset_ms] [num_messages]

#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <stdint.h>
#include <unistd.h>
#include <arpa/inet.h>
#include <netinet/in.h>
#include <sys/socket.h>
#include <sys/types.h>
#include <time.h>

// Lamportov sat klijenta. Klijent ima jednu nit, pa mutex nije potreban.
static int L = 0;

// Slanje: L = L + 1, vrati L (ta vrijednost ide u poruku).
static int on_send(void) {
  L = L + 1;
  return L;
}

// Primanje: L = max(L, L_msg) + 1, vrati L.
static int on_receive(int L_msg) {
  L = (L > L_msg ? L : L_msg) + 1;
  return L;
}

// Lokalni događaj: L = L + 1, vrati L.
static int on_local(void) {
  L = L + 1;
  return L;
}

// Simulirani zidni sat: stvarno vrijeme u ms + offset.
long offset_ms = 0;
static long wall_ms() {
  struct timespec ts;
  clock_gettime(CLOCK_REALTIME, &ts);
  return ts.tv_sec * 1000L + ts.tv_nsec / 1000000L + offset_ms;
}

// Simulira 0..3 lokalna događaja (svaki povećava L).
static int simulate_local_events() {
  int n = rand() % 4;
  for (int i = 0; i < n; i++) on_local();
  return n;
}

// ---- Socket pomoćne funkcije (profesorove, ne mijenjamo) ----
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
    if (n <= 0) return -1;
    p += n;
    len -= (size_t)n;
  }
  return 0;
}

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

int main(int argc, char** argv) {
  if (argc < 3 || argc > 5) {
    fprintf(stderr, "Usage: %s <host-ip> <port> [offset_ms] [num_messages]\n", argv[0]);
    return 1;
  }

  srand((unsigned int)time(NULL));

  const char* host = argv[1];
  int port = atoi(argv[2]);
  offset_ms = (argc >= 4) ? atoi(argv[3]) : 0;   // offset zidnog sata klijenta
  int num = (argc == 5) ? atoi(argv[4]) : 3;     // broj poruka
  if (num < 1) {
    fprintf(stderr, "num_messages must be >= 1\n");
    return 1;
  }

  int fd = socket(AF_INET, SOCK_STREAM, 0);
  if (fd < 0) { perror("socket"); return 1; }

  struct sockaddr_in addr;
  memset(&addr, 0, sizeof addr);
  addr.sin_family = AF_INET;
  addr.sin_port = htons((uint16_t)port);
  if (inet_pton(AF_INET, host, &addr.sin_addr) != 1) {
    fprintf(stderr, "Invalid address: %s\n", host);
    close(fd);
    return 1;
  }
  if (connect(fd, (struct sockaddr*)&addr, sizeof addr) < 0) {
    perror("connect");
    close(fd);
    return 1;
  }
  printf("[C] Connected to server on port %d\n", port);

  for (int seq = 1; seq <= num; seq++) {
    // 1) Lokalni događaji prije slanja
    int n_local = simulate_local_events();
    if (n_local > 0)
      printf("[C, %ld] %d local event(s), L=%d\n", wall_ms(), n_local, L);

    // 2) SLANJE: L++ pa pošalji tu vrijednost
    int L_out = on_send();
    if (send_msg(fd, seq, L_out) < 0) {
      perror("send");
      close(fd);
      return 1;
    }
    printf("[C, %ld] Sent seq=%d L=%d\n", wall_ms(), seq, L_out);

    // 3) Čekaj potvrdu servera
    int seq_ack, L_ack;
    if (recv_msg(fd, &seq_ack, &L_ack) < 0) {
      fprintf(stderr, "[C, %ld] Server closed the connection while waiting for ack of seq=%d\n", wall_ms(), seq);
      close(fd);
      return 1;
    }
    if (seq_ack != seq) {
      fprintf(stderr, "[C, %ld] Expected ack for seq=%d, got seq=%d (protocol error)\n", wall_ms(), seq, seq_ack);
      close(fd);
      return 1;
    }

    // 4) PRIMANJE potvrde: L = max(L, L_ack) + 1
    int L_after = on_receive(L_ack);
    printf("[C, %ld] Received ack seq=%d L_in=%d L_after=%d\n", wall_ms(), seq_ack, L_ack, L_after);
  }

  // Signal kraja (bez Lamport oznake)
  (void)send_msg(fd, -1, -1);
  close(fd);
  printf("[C] Done\n");
  return 0;
}
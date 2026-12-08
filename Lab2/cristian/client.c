// client.c - Cristianov algoritam (klijentska strana)
// Klijent svake sekunde pita server za vrijeme i podešava svoj (simulirani) sat.
// Build: gcc -Wall -o client client.c
// Run:   ./client <ip> <port> [offset_ms]

#include <stdio.h>
#include <stdlib.h>
#include <unistd.h>
#include <arpa/inet.h>
#include <sys/socket.h>
#include <stdint.h>
#include <stdatomic.h>
#include <time.h>

// Simulirani sat klijenta = stvarno vrijeme + g_offset.
// Atomic jer ga (u principu) može čitati/pisati više niti.
static _Atomic int64_t g_offset = 0;

static inline int64_t get_offset(void) { return atomic_load(&g_offset); }
static inline void set_offset(int64_t v) { atomic_store(&g_offset, v); }

// "Klijentov sat" u ms: stvarno vrijeme + offset.
static inline int64_t wall_ms(void) {
  struct timespec ts;
  clock_gettime(CLOCK_REALTIME, &ts);
  return ts.tv_sec * 1000LL + ts.tv_nsec / 1000000LL + get_offset();
}

static void run_client(const char *ip, int port) {
  // Spajanje na server preko TCP-a
  int fd = socket(AF_INET, SOCK_STREAM, 0);
  struct sockaddr_in addr = { 0 };
  addr.sin_family = AF_INET;
  addr.sin_port = htons(port);
  inet_pton(AF_INET, ip, &addr.sin_addr);
  if (connect(fd, (struct sockaddr *)&addr, sizeof addr) < 0) { perror("connect"); return; }

  for (int round = 1; ; round++) {           // radi dok server ne stane
    int req = 1;                             // sadržaj zahtjeva nije bitan
    int64_t t_server;

    int64_t t0 = wall_ms();                  // t0: klijentov sat PRIJE zahtjeva
    if (send(fd, &req, sizeof req, MSG_NOSIGNAL) != (ssize_t)sizeof req) break;
    if (recv(fd, &t_server, sizeof t_server, MSG_WAITALL) != (ssize_t)sizeof t_server) break;
    int64_t t1 = wall_ms();                  // t1: klijentov sat NAKON odgovora

    // 1) Round-trip time: koliko je ukupno trajala razmjena (po klijentovom satu).
    //    Oba vremena su mjerena istim satom pa se offset poništava u razlici.
    int64_t rtt = t1 - t0;

    // 2) Procjena trenutnog vremena servera: vrijeme koje je server poslao
    //    plus pola RTT-a (pretpostavka: odgovor je putovao pola puta).
    int64_t estimate = t_server + rtt / 2;

    // 3) Za koliko treba pomaknuti klijentov sat: gdje bi sat trebao biti (estimate)
    //    minus gdje je sada (t1). Pozitivno = pomakni naprijed, negativno = nazad.
    int64_t adjust = estimate - t1;

    // 4) Primijeni korekciju: novi offset = stari offset + adjust.
    //    Tako će wall_ms() od sada vraćati vrijednost bliže serverovom satu.
    set_offset(get_offset() + adjust);

    // Ispis: RTT, najveća moguća greška (±RTT/2), korekcija i novi offset (skew).
    printf("[Client] round %d: RTT=%lldms  error bound=+-%lldms adjust=%+lldms  new skew=%+lldms\n", round, (long long)rtt, (long long)(rtt / 2), (long long)adjust, (long long)get_offset());
    sleep(1);
  }
  close(fd);
}

int main(int argc, char **argv) {
  setvbuf(stdout, NULL, _IOLBF, 0);   // ispis red po red
  if (argc < 3) {
    fprintf(stderr, "Usage: %s <ip> <port> [offset_ms]\n", argv[0]);
    return 1;
  }
  if (argc > 3) set_offset(atoll(argv[3]));   // početni offset klijenta
  run_client(argv[1], atoi(argv[2]));
  return 0;
}
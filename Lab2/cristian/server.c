// server.c - Cristianov "time server" (profesorov kod, ne mijenjamo ga)
// Na svaki zahtjev klijenta odgovara svojim (simuliranim) vremenom.
// Build: gcc -Wall -o server server.c -pthread -lreadline
// Run:   ./server <port> [offset_ms] [delay_ms]

#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <strings.h>
#include <stdint.h>
#include <unistd.h>
#include <errno.h>
#include <time.h>
#include <arpa/inet.h>
#include <sys/socket.h>
#include <pthread.h>
#include <stdatomic.h>
#include <signal.h>
#include <readline/readline.h>
#include <readline/history.h>

// --- globalne varijable koje dijele sve niti ---
static _Atomic int64_t g_offset = 0;   // offset sata servera (mijenja se iz prompta)
static _Atomic int running = 1;        // zastavica rada servera
static int g_delay_ms = 0;             // umjetno kašnjenje odgovora (ms)
static int g_lfd = -1;                 // socket za slušanje

static inline int64_t get_offset(void) { return atomic_load(&g_offset); }
static inline void set_offset(int64_t v) { atomic_store(&g_offset, v); }

// Serverov sat u ms = stvarno vrijeme + offset.
static inline int64_t wall_ms(void) {
  struct timespec ts;
  clock_gettime(CLOCK_REALTIME, &ts);
  return ts.tv_sec * 1000LL + ts.tv_nsec / 1000000LL + atomic_load(&g_offset);
}

// Prazan handler: pri gašenju prekida accept/recv/nanosleep (EINTR) u nitima.
static void noop_handler(int sig) { (void)sig; }

// Zapis o klijentu u dvostruko povezanoj listi (za uredno gašenje).
struct client_entry {
  pthread_t tid;
  int client_fd;
  int adopted;
  struct client_entry *next;
  struct client_entry *prev;
};

static pthread_mutex_t list_mtx = PTHREAD_MUTEX_INITIALIZER;

static struct client_entry list_head = { .next = &list_head, .prev = &list_head };

static void list_insert_locked(struct client_entry *e) {
  e->prev = &list_head;
  e->next = list_head.next;
  e->next->prev = e;
  list_head.next = e;
  e->adopted = 0;
}

static void list_remove_locked(struct client_entry *e) {
  e->prev->next = e->next;
  e->next->prev = e->prev;
}

// Posluživanje jednog klijenta: primi zahtjev, očitaj sat, (kasni), pošalji vrijeme.
static void serve_client(int client) {
  for (;;) {
    int req;
    if (recv(client, &req, sizeof req, MSG_WAITALL) != (ssize_t)sizeof req)
      break;

    int64_t t_server = wall_ms();          // vrijeme se očitava PRIJE kašnjenja
    if (g_delay_ms > 0) {
      struct timespec ts = { 0, (long)g_delay_ms * 1000000L };
      if (nanosleep(&ts, NULL) < 0 && errno == EINTR)
        break;
    }
    if (send(client, &t_server, sizeof t_server, MSG_NOSIGNAL) != (ssize_t)sizeof t_server)
      break;
    if (!atomic_load(&running)) break;
  }
  close(client);
  printf("[Server] client disconnected\n");
}

static void *client_thread(void *arg) {
  struct client_entry *e = (struct client_entry *)arg;
  serve_client(e->client_fd);

  pthread_mutex_lock(&list_mtx);
  if (!e->adopted) {
    // Normalan završetak: odspoji nit i makni zapis iz liste.
    pthread_detach(pthread_self());
    list_remove_locked(e);
    pthread_mutex_unlock(&list_mtx);
    free(e);
  } else {
    // Gašenje je već preuzelo vlasništvo: ono će napraviti join i free.
    pthread_mutex_unlock(&list_mtx);
  }
  return NULL;
}

// Mrežna nit: prihvaća klijente i za svakog pokreće nit.
static void *accept_loop(void *arg) {
  (void)arg;
  for (;;) {
    if (!atomic_load(&running)) break;

    int client = accept(g_lfd, NULL, NULL);
    if (client < 0) {
      if (!atomic_load(&running)) break;
      if (errno == EINTR) continue;
      perror("accept");
      break;
    }
    printf("[Server] client connected\n");

    struct client_entry *e = malloc(sizeof *e);
    if (e == NULL) {
      perror("malloc");
      close(client);
      continue;
    }
    e->client_fd = client;
    e->adopted = 0;

    pthread_t tid;
    if (pthread_create(&tid, NULL, client_thread, e) != 0) {
      perror("pthread_create");
      close(client);
      free(e);
      continue;
    }
    e->tid = tid;

    pthread_mutex_lock(&list_mtx);
    list_insert_locked(e);
    pthread_mutex_unlock(&list_mtx);
  }
  close(g_lfd);
  return NULL;
}

// Uklanja razmake s početka i kraja unosa.
static char *trim_line(char *s) {
  char *p = s;
  while (*p == ' ' || *p == '\t') p++;
  char *q = p + strlen(p);
  while (q > p && (q[-1] == ' ' || q[-1] == '\t')) *--q = '\0';
  return p;
}

static void print_help(void) {
  printf("Commands:\n"
         "  <ms>            set simulated clock offset (e.g. 9000, -2500)\n"
         "  offset          show current offset\n"
         "  help            show this help\n"
         "  quit | exit | q  stop the server and exit (Ctrl-D also works)\n");
}

static void run_server(int port) {
  // Standardno postavljanje TCP servera: socket, bind, listen.
  int lfd = socket(AF_INET, SOCK_STREAM, 0);
  if (lfd < 0) { perror("socket"); return; }
  int yes = 1;
  setsockopt(lfd, SOL_SOCKET, SO_REUSEADDR, &yes, sizeof yes);
  struct sockaddr_in addr = { 0 };
  addr.sin_family = AF_INET;
  addr.sin_addr.s_addr = htonl(INADDR_ANY);
  addr.sin_port = htons(port);
  if (bind(lfd, (struct sockaddr *)&addr, sizeof addr) < 0) { perror("bind"); close(lfd); return; }
  if (listen(lfd, 16) < 0) { perror("listen"); close(lfd); return; }

  signal(SIGTERM, noop_handler);

  g_lfd = lfd;
  pthread_t tid;
  if (pthread_create(&tid, NULL, accept_loop, NULL) != 0) {
    perror("pthread_create");
    close(lfd);
    return;
  }

  printf("[Server] listening on port %d. Type 'help' for commands.\n", port);
  using_history();
  stifle_history(200);

  // Interaktivni prompt: upisom broja mijenjaš offset sata servera u hodu.
  for (;;) {
    char prompt[128];
    snprintf(prompt, sizeof prompt, "server[%+lld ms]> ", (long long)get_offset());
    char *line = readline(prompt);
    if (line == NULL) break;
    add_history(line);
    char *t = trim_line(line);
    if (*t == '\0') { free(line); continue; }

    if (strcasecmp(t, "quit") == 0 || strcasecmp(t, "exit") == 0 || strcmp(t, "q") == 0) {
      free(line);
      break;
    }
    if (strcasecmp(t, "help") == 0 || strcmp(t, "?") == 0) {
      print_help();
      free(line); continue;
    }
    if (strcasecmp(t, "offset") == 0 || strcasecmp(t, "status") == 0) {
      printf("[Server] current offset: %+lldms\n", (long long)get_offset());
      free(line); continue;
    }
    char *end;
    long long v = strtoll(t, &end, 10);
    if (end > t && *end == '\0') {
      set_offset((int64_t)v);
      printf("[Server] offset changed to %+lldms\n", (long long)get_offset());
    } else {
      printf("[Server] unknown command '%s' (try 'help')\n", t);
    }
    free(line);
  }

  // Gašenje: zaustavi prihvaćanje, pa zaustavi i spoji (join) svaku živu nit klijenta.
  atomic_store(&running, 0);
  pthread_kill(tid, SIGTERM);
  pthread_join(tid, NULL);

  for (;;) {
    pthread_mutex_lock(&list_mtx);
    struct client_entry *e = list_head.next;
    if (e == &list_head) {
      pthread_mutex_unlock(&list_mtx);
      break;
    }
    e->adopted = 1;                       // preuzmi vlasništvo
    list_remove_locked(e);
    pthread_mutex_unlock(&list_mtx);

    pthread_kill(e->tid, SIGTERM);        // prekini recv/nanosleep
    pthread_join(e->tid, NULL);
    free(e);
  }
}

int main(int argc, char **argv) {
  setvbuf(stdout, NULL, _IOLBF, 0);
  if (argc < 2) {
    fprintf(stderr, "Usage: %s <port> [offset_ms] [delay_ms]\n", argv[0]);
    return 1;
  }
  int port = atoi(argv[1]);
  if (argc > 2) set_offset(atoll(argv[2]));
  if (argc > 3) g_delay_ms = atoi(argv[3]);
  run_server(port);
  return 0;
}
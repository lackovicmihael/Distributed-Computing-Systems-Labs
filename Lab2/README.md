# Lab 2: Sinkronizacija vremena (Lamport + Cristian)

Okruženje: IMUNES na Debianu, dva računala (PC1 = 10.0.0.1, PC2 = 10.0.0.2) povezana linkom.

## Struktura

lab2/
├── lamport/    # Assignment 1: server.c, client.c
└── cristian/   # Assignment 2: server.c, client.c

## Priprema (jednom)

Prevedi na Debianu (domaćinu) i, ako čvorovi u IMUNES-u dijele datoteke s domaćinom ili imaju isti OS, pokreni unutar čvorova.
Ako čvorovi nemaju gcc/readline, kopiraj izvršne datoteke u čvorove.

## Assignment 1: Lamport

cd lab2/lamport
gcc -Wall -o server server.c -pthread
gcc -Wall -o client client.c

PC2 (server):  ./server 5000 <offset_ms>
PC1 (klijent): ./client 10.0.0.2 5000 <offset_ms> 5

Scenariji (server pa klijent; server zaustavi s Ctrl+C prije sljedećeg):

| Scenarij | Server (PC2)       | Klijent (PC1)                  |
|----------|--------------------|--------------------------------|
| 1        | ./server 5000 0    | ./client 10.0.0.2 5000 0 5     |
| 2        | ./server 5000 5000 | ./client 10.0.0.2 5000 -4000 5 |
| 3        | ./server 5000 -5000| ./client 10.0.0.2 5000 4000 5  |

Provjera: wall_ms vremena mogu proturječiti, ali L_after > L_in i L raste.

## Assignment 2: Cristian

cd lab2/cristian
gcc -Wall -o server server.c -pthread -lreadline
gcc -Wall -o client client.c

PC2 (server):  ./server 5000 9000
PC1 (klijent): ./client 10.0.0.2 5000 0

- Klijent radi u petlji svake sekunde (zaustavi Ctrl+C).
- Promjena offseta servera: u promptu servera upiši broj (npr. -2500) i Enter.
- Test ispravnosti: u 1. krugu adjust ≈ +9000, poslije ≈ 0.

### Kašnjenje na linku (IMUNES)

1. Prvo promatraj bez kašnjenja i snimi ispis (RTT, error bound, adjust).
2. Dok eksperiment radi, na linku PC1-PC2 postavi događaj:
   1 delay rand 10000 100000 1
   (točan način unosa i jedinice provjeri u uputama IMUNES-a/vježbe)
3. Promatraj ponovno i snimi ispis.
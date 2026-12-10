# Lab 3: Leader Election (Bully i Ring)

Implementacija Bully i Ring algoritma za izbor vođe u C-u (UDP heartbeat, TCP gossip i TCP election port, pthreads), pokretanje u IMUNES-u (Debian) i analiza logova.

## Datoteke

| Datoteka | Opis |
|---|---|
| `bully.c` | Predložak + Bully algoritam u `leader_election_thread()` |
| `ring.c` | Predložak + Ring algoritam u `leader_election_thread()` |
| `analyze.py` | Obrada logova: broj poruka, trajanje, usporedba, vizualizacija |

Predložak je izmijenjen samo na dva mjesta: implementacija u `leader_election_thread()` i REPL naredbe `elect` i `msgs`.

## Zahtjevi (Debian)

```bash
sudo apt install gcc libreadline-dev python3 python3-matplotlib
```

## Prevođenje

```bash
gcc -O2 -Wall -o bully bully.c -pthread -lreadline
gcc -O2 -Wall -o ring  ring.c  -pthread -lreadline
```

Binarne datoteke moraju biti dostupne u svakom IMUNES čvoru (dijeljeni direktorij ili `hcp`).

## Topologija

pc1–pc4 spojeni na router1, router1 spojen na router2, pc5–pc8 spojeni na router2. ID čvora = broj PC-a, svi koriste portove `5001 5002 5003` (heartbeat, gossip, election).

| PC | ID | IP |
|---|---|---|
| pc1 | 1 | 10.0.0.20 |
| pc2 | 2 | 10.0.1.20 |
| pc3 | 3 | 10.0.2.20 |
| pc4 | 4 | 10.0.3.20 |
| pc5 | 5 | 10.0.5.20 |
| pc6 | 6 | 10.0.6.20 |
| pc7 | 7 | 10.0.7.20 |
| pc8 | 8 | 10.0.8.20 |

## Pokretanje čvorova

U konzoli svakog PC-a, redom pc1 do pc8 (razmak par sekundi). Prvi čvor nema bootstrap, ostali koriste `10.0.0.20 5002`. Za Ring zamijenite `./bully` s `./ring`. Algoritme **ne pokrećite istovremeno** (isti portovi).

- `D` je direktorij za logove ove faze (npr. `bully_f1`, `ring_demo`)
- `DL` je umjetno kašnjenje po poruci u ms (`20` za mjerenja, `300` za scenarije C/D)

```bash
# pc1
D=bully_f1; DL=20; mkdir -p $D
SEND_DELAY_MS=$DL ./bully 1 10.0.0.20 5001 5002 5003 2>&1 | tee -a $D/node_1.log | grep --line-buffered -v PING

# pc2
D=bully_f1; DL=20; mkdir -p $D
SEND_DELAY_MS=$DL ./bully 2 10.0.1.20 5001 5002 5003 10.0.0.20 5002 2>&1 | tee -a $D/node_2.log | grep --line-buffered -v PING

# pc3 .. pc8: isto, samo promijeniti ID, vlastiti IP i ime loga
#   pc3: 3 10.0.2.20   node_3.log      pc6: 6 10.0.6.20   node_6.log
#   pc4: 4 10.0.3.20   node_4.log      pc7: 7 10.0.7.20   node_7.log
#   pc5: 5 10.0.5.20   node_5.log      pc8: 8 10.0.8.20   node_8.log
```

`grep -v PING` sakriva heartbeat šum u konzoli (u logu ostaje). Zbog njega se tipkano ne vidi do Entera, ali naredbe rade.

## REPL naredbe (u konzoli čvora)

`help`, `info`, `nodes`, `leader`, `hello <ip> <gossip_port>`, `elect` (ručno pokreni izbor), `msgs` (kumulativni broj poslanih poruka izbora), `quit`.

Prije svakog pokusa: `nodes` (svi `dead=0`) i `leader` (isti na svima, najviši ID).

## Eksperimenti (5.3)

**Broj poruka i vrijeme:** za N = 8, 6, 4 napravite `elect` na pc1 (najniži ID) i na najvišem čvoru, najmanje 3 puta, razmak ≥ 10 s. N smanjujete s `quit` na najvišim čvorovima (pričekajte ~20 s i provjerite `leader`).

**Scenariji** (svi čvorovi pokrenuti, vođa = 8). Ubijanje čvora, s hosta (ime eksperimenta iz IMUNES-a):

```bash
date +%s%3N; himage pc8@<eid> pkill -9 bully     # za Ring: pkill -9 ring
```

| Scenarij | Postupak |
|---|---|
| A: vođa pada | `pkill` na pc8, čekati ~20 s |
| B: najviši se vraća | ponovno pokrenuti pc8 |
| C: srednji čvor pada tijekom izbora | `DL=300`; `elect` na pc1, odmah `pkill` na pc5 |
| D: initiator pada nakon starta | `DL=300`; `elect` na pc2, odmah `pkill` na pc2 |
| E: particija | na router1: `ifconfig <eth_prema_router2> down` |
| F: spajanje | na router1: `ifconfig <eth_prema_router2> up` |

Nakon svakog scenarija provjeriti `leader` na svim živim čvorovima.

## Analiza logova

Svi `node_*.log` jednog pokusa moraju biti u jednom direktoriju. Format loga: `[node 3] t=<ms> SEND ELECTION -> 5`.

```bash
# runde: init, N, poruke po tipu, trajanje (zadnji END - prvi START)
python3 analyze.py runs bully_f1 --gap 1500 --manual --which low  --algo bully --csv results.csv
python3 analyze.py runs bully_f1 --gap 1500 --manual --which high --algo bully --csv results.csv
python3 analyze.py runs ring_f1  --gap 1500 --manual --which low  --algo ring  --csv results.csv

# prosjeci po (algoritam, N, inicijator) + compare.png
python3 analyze.py compare results.csv

# vizualizacija toka poruka (5.6): <out>_events.csv + <out>.png
python3 analyze.py flow bully_demo --out bully_flow
```

Opcije za `runs`: `--manual` (samo izbori pokrenuti s `elect`), `--which low|high` (najniži/najviši inicijator), `--skip 22,36` (izostavi runde po rednom broju), `--gap` (razmak u ms koji razdvaja runde). Identični retci se ne dupliciraju u CSV-u.

## Očekivani broj poruka

| | Formula | N=4 | N=6 | N=8 |
|---|---|---|---|---|
| Bully, inicijator najniži | `N² − 1` | 15 | 35 | 63 |
| Bully, inicijator najviši | `N − 1` | 3 | 5 | 7 |
| Ring | `2N` | 8 | 12 | 16 |

Trajanja ovise o umjetnom kašnjenju (`SEND_DELAY_MS`) i pokazuju strukturu algoritma, ne stvarnu mrežu.
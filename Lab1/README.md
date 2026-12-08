# README – Publish-Subscribe sustav

## 1. Opis

Vježba implementira TCP Publish-Subscribe sustav u C++-u. Server omogućuje povezivanje više klijenata, pretplatu na teme (`SUBSCRIBE`), objavu poruka (`PUBLISH`) i odjavu (`UNSUBSCRIBE`).

Vježba se izvodi u **IMUNES okruženju na Debianu**.

## 2. Pokretanje okruženja

1. Pokrenuti IMUNES i otvoriti pripremljenu mrežnu topologiju.
2. Pokrenuti simulaciju mreže.
3. Otvoriti terminal na čvoru koji će biti server.
4. Otvoriti terminale na čvorovima koji će biti klijenti.
5. Provjeriti IP adresu serverova čvora naredbom:

```bash
ip -4 addr
```

## 3. Kompajliranje

U direktoriju koji sadrži `server.cpp` i `client.cpp` pokrenuti:

```bash
g++ -std=c++11 -Wall -Wextra -pthread server.cpp -o server
g++ -std=c++11 -Wall -Wextra -pthread client.cpp -o client
```

## 4. Pokretanje servera

Na serverovu čvoru pokrenuti:

```bash
./server
```

Server sluša na portu **8080** i čeka povezivanje klijenata.

## 5. Pokretanje klijenata

U `client.cpp` potrebno je postaviti IP adresu serverova čvora umjesto `127.0.0.1`, ako se klijent i server nalaze na različitim mrežnim čvorovima.

Nakon promjene ponovno kompajlirati klijenta:

```bash
g++ -std=c++11 -Wall -Wextra -pthread client.cpp -o client
```

Na svakom klijentskom čvoru pokrenuti:

```bash
./client
```

## 6. Dostupne naredbe

| Naredba | Opis |
|---|---|
| `SUBSCRIBE sport` | Pretplata na temu `sport` |
| `UNSUBSCRIBE sport` | Odjava s teme `sport` |
| `PUBLISH sport Bok svima!` | Objavljivanje poruke na temu `sport` |
| `HELP` | Prikaz dostupnih naredbi |
| `exit` | Izlaz iz klijenta |

## 7. Primjer testiranja

Pokrenuti server i najmanje dva klijenta.

**Klijent 1:**
```text
SUBSCRIBE sport
```

**Klijent 2:**
```text
SUBSCRIBE sport
PUBLISH sport Pozdrav svim pretplatnicima!
```

Poruku bi trebali primiti svi klijenti pretplaćeni na temu `sport`.

Zatim testirati odjavu:

```text
UNSUBSCRIBE sport
```

Nakon odjave klijent više ne bi trebao primati nove poruke s te teme.

## 8. Napomena

Server i klijenti moraju biti pokrenuti istovremeno. Potrebno je koristiti ispravnu IP adresu serverova čvora i port `8080`.

Projekt uključuje osnovnu zaštitu konkurentnog pristupa pomoću mutexa te automatsko uklanjanje klijenta iz pretplata nakon prekida veze.
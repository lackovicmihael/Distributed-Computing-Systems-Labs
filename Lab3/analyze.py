#!/usr/bin/env python3
"""
analyze.py - obrada logova čvorova (format:  [node 3] t=123456 SEND ELECTION -> 5)

  python3 analyze.py runs <logdir> [--gap 5000] [--algo bully] [--manual] [--csv results.csv]  (N se prepozna sam)
        -> iz logova izdvoji pojedine izbore: broj poruka i trajanje (prvi START -> zadnji END)
  python3 analyze.py flow <logdir> [--out flow]
        -> events.csv (node,event,type,peer,t_ms) + flow.png (dijagram tijeka poruka)   [zadatak 5.6]
  python3 analyze.py compare <results.csv>
        -> prosjeke po (algoritam, N), tablica + graf trajanja i broja poruka
"""
import re, sys, glob, csv, argparse, collections, os

LINE = re.compile(r'\[node (\d+)\] t=(\d+) (.*)')

def load(logdir):
    ev = []   # (t, node, kind, type, peer, rest)
    for f in glob.glob(f'{logdir}/node_*.log'):
        for line in open(f, errors='ignore'):
            for m in LINE.finditer(line):
                node, t, rest = int(m.group(1)), int(m.group(2)), m.group(3).strip()
                m2 = re.match(r'(SEND|RECV) (\w+) (->|<-) (?:initiator )?(\d+)', rest)
                if m2:
                    ev.append((t, node, m2.group(1), m2.group(2), int(m2.group(4)), rest))
                elif rest.startswith('ELECTION_START'):
                    ev.append((t, node, 'START', '', -1, rest))
                elif rest.startswith('ELECTION_END'):
                    ev.append((t, node, 'END', '', -1, rest))
    ev.sort()
    return ev

def split_runs(ev, gap):
    runs, cur, last = [], [], None
    for e in ev:
        if e[2] not in ('SEND', 'START', 'END'):
            continue
        if last is not None and e[0] - last > gap:
            runs.append(cur); cur = []
        cur.append(e); last = e[0]
    if cur: runs.append(cur)
    return runs

def cmd_runs(a):
    runs = split_runs(load(a.logdir), a.gap)
    rows = []
    print(f'{"run":>3} {"init":>4} {"N":>3} {"msgs":>5} {"ELECTION":>8} {"OK":>4} {"COORD":>6} {"duration_ms":>11} {"reason":<10} leader(s)')
    for i, r in enumerate(runs, 1):
        sends = [e for e in r if e[2] == 'SEND']
        types = collections.Counter(e[3] for e in sends)
        starts = [e for e in r if e[2] == 'START']
        ends = [e for e in r if e[2] == 'END']
        if not starts or not ends:
            continue
        reason = re.search(r'reason=(\w+)', starts[0][5])
        reason = reason.group(1) if reason else '?'
        if a.manual and not any('reason=manual' in e[5] for e in starts):
            continue
        n_auto = len({e[1] for e in ends})          # N = koliko je čvorova prihvatilo vođu
        ids = {e[1] for e in ends}
        which = 'low' if starts[0][1] == min(ids) else ('high' if starts[0][1] == max(ids) else 'mid')
        if a.which and which != a.which:
            continue
        if i in a.skip:
            continue
        n = a.n if a.n else n_auto
        dur = max(e[0] for e in ends) - min(e[0] for e in starts)
        leaders = sorted({re.search(r'leader=(\d+)', e[5]).group(1) for e in ends})
        print(f'{i:>3} {starts[0][1]:>4} {n:>3} {len(sends):>5} {types["ELECTION"]:>8} {types["OK"]:>4} {types["COORDINATOR"]:>6} {dur:>11} {reason:<10} {",".join(leaders)}')
        rows.append([a.algo, n, i, len(sends), dur, which, os.path.basename(os.path.normpath(a.logdir))])
    if a.csv and rows:
        new = not glob.glob(a.csv)
        old = set()
        if not new:
            old = {tuple(r) for r in csv.reader(open(a.csv))}
        added = [r for r in rows if tuple(str(x) for x in r) not in old]   # bez duplikata
        with open(a.csv, 'a', newline='') as f:
            w = csv.writer(f)
            if new: w.writerow(['algo', 'n', 'run', 'msgs', 'duration_ms', 'which', 'src'])
            w.writerows(added)
        print(f'-> dodano {len(added)} novih redaka u {a.csv} (preskočeno duplikata: {len(rows)-len(added)})')

def cmd_flow(a):
    ev = load(a.logdir)
    if not ev:
        print('nema događaja'); return
    t0 = ev[0][0]
    with open(a.out + '_events.csv', 'w', newline='') as f:
        w = csv.writer(f); w.writerow(['node', 'event', 'type', 'peer', 't_ms'])
        for t, node, kind, typ, peer, _ in ev:
            if kind in ('SEND', 'RECV'): w.writerow([node, kind, typ, peer, t - t0])
    print(f'-> {a.out}_events.csv')
    try:
        import matplotlib; matplotlib.use('Agg'); import matplotlib.pyplot as plt
    except ImportError:
        print('matplotlib nije instaliran (pip install matplotlib)'); return
    # sparivanje SEND (src->dst) s odgovarajućim RECV na dst, po redu
    recvs = collections.defaultdict(list)
    for t, node, kind, typ, peer, _ in ev:
        if kind == 'RECV': recvs[(typ, peer, node)].append(t)
    colors = {'ELECTION': 'tab:blue', 'OK': 'tab:green', 'COORDINATOR': 'tab:red'}
    fig, ax = plt.subplots(figsize=(11, 5))
    nodes = sorted({e[1] for e in ev})
    used = set()
    for t, src, kind, typ, dst, _ in ev:
        if kind != 'SEND': continue
        q = recvs.get((typ, src, dst), [])
        tr = q.pop(0) if q else t
        ax.annotate('', xy=((max(tr, t) - t0), dst), xytext=((t - t0), src),
                    arrowprops=dict(arrowstyle='->', color=colors.get(typ, 'gray'), lw=1))
        used.add(typ)
    for typ in used: ax.plot([], [], color=colors.get(typ, 'gray'), label=typ)
    ax.set_yticks(nodes); ax.set_ylabel('čvor (ID)'); ax.set_xlabel('vrijeme od prve poruke [ms]')
    ax.set_xlim(-1, max(e[0] for e in ev) - t0 + 1); ax.set_ylim(min(nodes) - .5, max(nodes) + .5)
    ax.grid(alpha=.3); ax.legend(); ax.set_title('Tijek poruka izbora vođe')
    fig.tight_layout(); fig.savefig(a.out + '.png', dpi=130)
    print(f'-> {a.out}.png')

def cmd_compare(a):
    data = collections.defaultdict(list)
    for r in csv.DictReader(open(a.csvfile)):
        data[(r['algo'] + ('-' + r['which'] if r.get('which') else ''), int(r['n']))].append((int(r['msgs']), int(r['duration_ms'])))
    print(f'{"algo":<7}{"N":>3} {"runs":>5} {"avg msgs":>9} {"avg time ms":>12}')
    for (algo, n), v in sorted(data.items()):
        print(f'{algo:<7}{n:>3} {len(v):>5} {sum(x[0] for x in v)/len(v):>9.1f} {sum(x[1] for x in v)/len(v):>12.1f}')
    try:
        import matplotlib; matplotlib.use('Agg'); import matplotlib.pyplot as plt
    except ImportError:
        return
    fig, axs = plt.subplots(1, 2, figsize=(11, 4))
    for algo in sorted({k[0] for k in data}):
        ns = sorted(n for (al, n) in data if al == algo)
        axs[0].plot(ns, [sum(x[1] for x in data[(algo, n)]) / len(data[(algo, n)]) for n in ns], 'o-', label=algo)
        axs[1].plot(ns, [sum(x[0] for x in data[(algo, n)]) / len(data[(algo, n)]) for n in ns], 'o-', label=algo)
    axs[0].set_title('Trajanje izbora'); axs[0].set_xlabel('N'); axs[0].set_ylabel('ms')
    axs[1].set_title('Broj poruka'); axs[1].set_xlabel('N'); axs[1].set_ylabel('poruka')
    for ax in axs: ax.grid(alpha=.3); ax.legend()
    fig.tight_layout(); fig.savefig('compare.png', dpi=130); print('-> compare.png')

p = argparse.ArgumentParser(); sp = p.add_subparsers(dest='cmd', required=True)
r = sp.add_parser('runs'); r.add_argument('logdir'); r.add_argument('--gap', type=int, default=5000)
r.add_argument('--algo', default='?'); r.add_argument('--n', type=int, default=0); r.add_argument('--csv'); r.add_argument('--manual', action='store_true', help='samo izbori pokrenuti naredbom elect'); r.add_argument('--skip', default='', type=lambda v: {int(x) for x in v.split(',') if x}, help='brojevi rundi koje treba izostaviti, npr. 22,36,37'); r.add_argument('--which', choices=['low','high'], help='samo izbori kojima je inicijator najniži (low) ili najviši (high) ID')
f = sp.add_parser('flow'); f.add_argument('logdir'); f.add_argument('--out', default='flow')
c = sp.add_parser('compare'); c.add_argument('csvfile')
a = p.parse_args()
{'runs': cmd_runs, 'flow': cmd_flow, 'compare': cmd_compare}[a.cmd](a)

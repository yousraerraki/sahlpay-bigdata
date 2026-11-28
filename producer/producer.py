"""
producer.py - Générateur de transactions SahlPay

Deux modes :

  1) Fichier (historique pour les Parties 2 et 3) :
       python producer.py --mode file --n 50000
     -> écrit transactions_history.jsonl (un événement JSON par ligne)

  2) Kafka (flux temps réel pour les Parties 4 et 5) :
       python producer.py --mode kafka --rate 20
     -> publie environ 20 événements par seconde dans le topic "transactions"
       (clé du message = tx_id, valeur = événement JSON en UTF-8)
       Ajoutez --dry-run pour afficher les événements sans Kafka.
"""

import argparse
import heapq
import json
import os
import random
import signal
import sys
import time
from collections import Counter
from datetime import datetime, timezone

# --------------------------------------------------------------------------
# Paramètres de la simulation
# --------------------------------------------------------------------------
CITY_SHARE = {"Casablanca": 0.34, "Rabat": 0.17, "Marrakech": 0.15,
              "Fès": 0.12, "Tanger": 0.12, "Agadir": 0.10}
N_WALLETS = 8000            # W-10000 ... W-17999
FIRST_WALLET = 10000

P_P2P = 0.28                # part des transferts entre particuliers
P_SHARED_DEVICE = 0.07      # compte qui partage le téléphone d'un proche (famille)
MAX_FAMILY_DEVICE = 3       # nombre maximal de comptes sur un téléphone familial
P_SECOND_DEVICE = 0.05      # compte ayant changé de téléphone
P_TRAVEL = 0.05             # paiement chez un commerçant d'une autre ville
P_UNKNOWN_MERCHANT = 0.002  # commerçant absent du référentiel (arête orpheline)
P_ABANDON = 0.006           # transaction initiée puis abandonnée (pas d'état final)
P_REJECT = 0.03             # rejet de base à l'autorisation
P_REJECT_LATE = 0.008       # rejet après autorisation
P_REVERSE = 0.006           # transaction validée puis annulée (remboursement)
P_LATE = 0.05               # événement en retard
MAX_LATE_S = 15 * 60        # retard maximal : 15 minutes
P_DUP = 0.02                # doublon

CATEGORY_MIX = {"epicerie": 0.26, "supermarche": 0.12, "telecom": 0.10, "restauration": 0.11,
                "cafe": 0.10, "carburant": 0.09, "e-commerce": 0.09, "pharmacie": 0.07,
                "habillement": 0.03, "transport": 0.03}
# montant : (médiane, dispersion log-normale, min, max) en MAD
AMOUNT = {"epicerie": (60, 0.7, 5, 900), "supermarche": (350, 0.7, 20, 4000),
          "restauration": (120, 0.6, 15, 1500), "cafe": (30, 0.5, 8, 250),
          "carburant": (300, 0.4, 50, 1200), "e-commerce": (400, 1.0, 30, 15000),
          "pharmacie": (110, 0.8, 10, 3000), "habillement": (350, 0.7, 50, 6000),
          "transport": (80, 0.9, 6, 900), "P2P": (250, 1.0, 10, 20000)}
TELECOM_AMOUNTS = [10, 20, 30, 50, 100, 200]
TELECOM_WEIGHTS = [20, 25, 10, 25, 15, 5]

# Volume selon l'heure de event_time (UTC ; heure locale = UTC + 1)
HOURLY = [0.15, 0.08, 0.05, 0.05, 0.06, 0.15, 0.40, 0.80, 1.10, 1.30, 1.40, 1.80,
          2.00, 1.70, 1.30, 1.20, 1.30, 1.70, 2.10, 2.20, 1.80, 1.10, 0.60, 0.30]

# Taux des comportements particuliers (part des nouvelles transactions)
P_SCN_A = 0.0135
P_SCN_B = 0.0085
P_SCN_C = 0.0010


def iso(ts):
    return datetime.fromtimestamp(int(ts), tz=timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")


def lognormal_amount(rng, spec):
    med, sigma, lo, hi = spec
    return min(hi, max(lo, med * rng.lognormvariate(0.0, sigma)))


class Picker:
    """Tirage pondéré rapide (poids cumulés précalculés)."""

    def __init__(self, items, weights):
        self.items = list(items)
        acc, self.cum = 0.0, []
        for w in weights:
            acc += w
            self.cum.append(acc)

    def pick(self, rng):
        return rng.choices(self.items, cum_weights=self.cum)[0]


# --------------------------------------------------------------------------
# Population : comptes, appareils, contacts, commerçants
# --------------------------------------------------------------------------
class Population:
    def __init__(self, merchants, seed):
        rng = random.Random(seed)
        srng = random.Random(f"sahlpay/{seed}")
        self.cities = list(CITY_SHARE)
        city_pick = Picker(self.cities, [CITY_SHARE[c] for c in self.cities])

        self.wallets = [f"W-{FIRST_WALLET + i}" for i in range(N_WALLETS)]
        self.city = {w: city_pick.pick(rng) for w in self.wallets}
        self.activity = {w: rng.lognormvariate(0.0, 0.9) for w in self.wallets}
        self.popularity = {w: rng.paretovariate(1.8) for w in self.wallets}

        # comportements particuliers
        pool = list(self.wallets)
        srng.shuffle(pool)
        self.grp_a = pool[:30]
        self.grp_b = pool[30:32]
        self.grp_c = [pool[32:35], pool[35:38]]
        grp_a_city = srng.choice(self.cities)
        for w in self.grp_a:
            self.city[w] = grp_a_city
            self.activity[w] = 0.0
            self.popularity[w] = 0.0

        # appareils
        used_ids = set()

        def new_device():
            while True:
                d = f"D-{rng.getrandbits(24):06x}"
                if d not in used_ids:
                    used_ids.add(d)
                    return d

        self.devices = {}
        family = {c: [] for c in self.cities}     # appareils pouvant être partagés
        dev_users = Counter()
        for w in self.wallets:
            if w in self.grp_a:
                continue
            c = self.city[w]
            if family[c] and rng.random() < P_SHARED_DEVICE:
                d = rng.choice(family[c])
            else:
                d = new_device()
                family[c].append(d)
            dev_users[d] += 1
            if dev_users[d] >= MAX_FAMILY_DEVICE and d in family[c]:
                family[c].remove(d)
            devs = [d]
            if rng.random() < P_SECOND_DEVICE:
                devs.append(new_device())
            self.devices[w] = devs
        shared = new_device()
        for w in self.grp_a:
            self.devices[w] = [shared]

        # contacts (bénéficiaires habituels des transferts)
        normal = [w for w in self.wallets if w not in self.grp_a]
        by_city = {c: [w for w in normal if self.city[w] == c] for c in self.cities}
        pop_city = {c: Picker(by_city[c], [self.popularity[w] for w in by_city[c]]) for c in self.cities}
        pop_all = Picker(normal, [self.popularity[w] for w in normal])
        self.contacts = {w: [] for w in self.wallets}
        for w in normal:
            for _ in range(rng.randint(2, 8)):
                v = pop_city[self.city[w]].pick(rng) if rng.random() < 0.85 else pop_all.pick(rng)
                if v != w and v not in self.contacts[w]:
                    self.contacts[w].append(v)
                    if rng.random() < 0.4 and w not in self.contacts[v]:
                        self.contacts[v].append(w)
                    # cercle d'amis : on connaît aussi certains contacts de ses contacts
                    if self.contacts[v] and rng.random() < 0.3:
                        u = rng.choice(self.contacts[v])
                        if u != w and u not in self.contacts[w]:
                            self.contacts[w].append(u)
        self.by_city = by_city
        self.payers = Picker(normal, [self.activity[w] for w in normal])
        self.normal = normal

        # commerçants
        self.merchants = {m["merchant_id"]: m for m in merchants}
        self.m_pick = {}
        mw = {m["merchant_id"]: rng.lognormvariate(0.0, 0.8) for m in merchants}
        for cat in CATEGORY_MIX:
            ms = [m for m in merchants if m["category"] == cat]
            if not ms:
                continue
            self.m_pick[(cat, None)] = Picker([m["merchant_id"] for m in ms], [mw[m["merchant_id"]] for m in ms])
            for c in self.cities:
                mc = [m for m in ms if m["city"] == c]
                if mc:
                    self.m_pick[(cat, c)] = Picker([m["merchant_id"] for m in mc],
                                                   [mw[m["merchant_id"]] for m in mc])
        self.cat_pick = Picker([c for c in CATEGORY_MIX if (c, None) in self.m_pick],
                               [CATEGORY_MIX[c] for c in CATEGORY_MIX if (c, None) in self.m_pick])

    def device_of(self, rng, w):
        devs = self.devices[w]
        return devs[0] if len(devs) == 1 or rng.random() < 0.88 else devs[1]


# --------------------------------------------------------------------------
# Simulateur (événements discrets)
# --------------------------------------------------------------------------
class Simulator:
    def __init__(self, pop, rng, start_ts, tx_per_s, use_profile, tx_counter=1):
        self.pop = pop
        self.rng = rng
        self.t = float(start_ts)
        self.tx_per_s = tx_per_s
        self.use_profile = use_profile
        self.lam_max = tx_per_s * (max(HOURLY) if use_profile else 1.0)
        self.tx_no = tx_counter
        self.heap = []
        self.seq = 0
        self.stats = Counter()
        self._push(self.t + rng.expovariate(self.lam_max), "NEW", None)

    def _push(self, ts, kind, payload):
        self.seq += 1
        heapq.heappush(self.heap, (ts, self.seq, kind, payload))

    # ---- choix d'une transaction ----------------------------------------
    def _new_tx(self, t):
        rng, pop = self.rng, self.pop
        r = rng.random()
        if r < P_SCN_A:
            self._tx_a(t)
            return
        r -= P_SCN_A
        if r < P_SCN_B:
            self._tx_b(t)
            return
        r -= P_SCN_B
        if r < P_SCN_C:
            self._tx_c(t, rng.randrange(len(pop.grp_c)), 0, None)
            return
        payer = pop.payers.pick(rng)
        if rng.random() < P_P2P:
            self._p2p_normal(t, payer)
        else:
            self._p2m_normal(t, payer)

    def _p2m_normal(self, t, payer):
        rng, pop = self.rng, self.pop
        home = pop.city[payer]
        cat = pop.cat_pick.pick(rng)
        if rng.random() < P_UNKNOWN_MERCHANT:
            merchant, city = f"M-{rng.randint(901, 999)}", home
            channel = rng.choice(["QR", "APP"])
        elif cat == "e-commerce":
            merchant, city, channel = pop.m_pick[(cat, None)].pick(rng), home, "APP"
        else:
            c = home if rng.random() >= P_TRAVEL else rng.choice(pop.cities)
            key = (cat, c) if (cat, c) in pop.m_pick else (cat, None)
            merchant = pop.m_pick[key].pick(rng)
            city = pop.merchants[merchant]["city"]
            channel = rng.choices(["QR", "APP", "USSD"], [0.70, 0.18, 0.12])[0]
        if cat == "telecom":
            amount = rng.choices(TELECOM_AMOUNTS, TELECOM_WEIGHTS)[0]
        else:
            amount = lognormal_amount(rng, AMOUNT[cat])
            if cat == "carburant" and rng.random() < 0.6:
                amount = max(50, round(amount / 50) * 50)
        self._lifecycle(t, "P2M", payer, merchant, pop.device_of(rng, payer), city, channel, amount)

    def _p2p_normal(self, t, payer):
        rng, pop = self.rng, self.pop
        contacts = pop.contacts[payer]
        r = rng.random()
        if contacts and r < 0.85:
            payee = rng.choice(contacts)
        elif r < 0.95:
            payee = rng.choice(pop.by_city[pop.city[payer]])
        else:
            payee = rng.choice(pop.normal)
        if payee == payer:
            payee = rng.choice(pop.normal)
            if payee == payer:
                return
        amount = lognormal_amount(rng, AMOUNT["P2P"])
        if rng.random() < 0.6:
            amount = max(10, round(amount / 10) * 10)
        channel = rng.choices(["APP", "USSD", "QR"], [0.72, 0.23, 0.05])[0]
        self._lifecycle(t, "P2P", payer, payee, pop.device_of(rng, payer), pop.city[payer], channel, amount)

    def _tx_a(self, t):
        rng, pop = self.rng, self.pop
        payer = rng.choice(pop.grp_a)
        dev = pop.devices[payer][0]
        if rng.random() < 0.75:
            if rng.random() < 0.5:
                merchant = pop.m_pick[("telecom", None)].pick(rng)
                amount = rng.choice([100, 200, 200])
            else:
                merchant = pop.m_pick[("e-commerce", None)].pick(rng)
                amount = lognormal_amount(rng, (900, 0.5, 200, 5000))
            self._lifecycle(t, "P2M", payer, merchant, dev, pop.city[payer], "APP", amount, p_reject=0.22)
        else:
            payee = rng.choice(pop.normal)
            amount = round(rng.uniform(200, 1500) / 10) * 10
            self._lifecycle(t, "P2P", payer, payee, dev, pop.city[payer], "APP", amount, p_reject=0.22)

    def _tx_b(self, t):
        rng, pop = self.rng, self.pop
        payee = rng.choice(pop.grp_b)
        payer = rng.choice(pop.normal)
        if payer in pop.grp_b:
            return
        amount = rng.uniform(15, 95)
        if rng.random() < 0.5:
            amount = round(amount)
        channel = rng.choices(["APP", "USSD"], [0.6, 0.4])[0]
        self._lifecycle(t, "P2P", payer, payee, pop.device_of(rng, payer), pop.city[payer], channel, amount)

    def _tx_c(self, t, k, leg, amount):
        rng, pop = self.rng, self.pop
        ring = pop.grp_c[k]
        payer, payee = ring[leg], ring[(leg + 1) % 3]
        if amount is None:
            amount = rng.uniform(3000, 9500)
        else:
            amount *= rng.uniform(0.97, 0.995)
        self._lifecycle(t, "P2P", payer, payee, pop.devices[payer][0], pop.city[payer], "APP", amount,
                        p_reject=0.01)
        if leg < 2:
            self._push(t + rng.uniform(180, 1500), "LEG", (k, leg + 1, amount))

    # ---- cycle de vie d'une transaction ---------------------------------
    def _lifecycle(self, t, tx_type, payer, payee, device, city, channel, amount, p_reject=None):
        rng = self.rng
        tx_id = f"TX-{self.tx_no:08d}"
        self.tx_no += 1
        self.stats["tx"] += 1
        base = {"tx_id": tx_id, "type": tx_type, "payer_wallet": payer, "payee_id": payee,
                "device_id": device, "city": city, "channel": channel}
        amount = float(round(amount, 2))

        def ev(status, ts):
            e = dict(base)
            e.update({"status": status, "amount_mad": amount, "event_time": iso(ts)})
            self._emit(ts, e)

        ev("INITIATED", t)
        if rng.random() < P_ABANDON:
            return
        if p_reject is None:
            p_reject = P_REJECT + (0.03 if channel == "USSD" else 0) + (0.04 if amount > 2000 else 0)
        t1 = t + (rng.uniform(4, 25) if channel == "USSD" else rng.uniform(1, 8))
        if rng.random() < p_reject:
            ev("REJECTED", t1)
            return
        ev("AUTHORIZED", t1)
        t2 = t1 + (rng.uniform(1, 10) if channel == "QR" else rng.uniform(2, 40))
        if rng.random() < P_REJECT_LATE:
            ev("REJECTED", t2)
            return
        ev("COMPLETED", t2)
        if rng.random() < P_REVERSE:
            ev("REVERSED", t2 + rng.uniform(300, 6 * 3600))

    def _emit(self, ts, event):
        rng = self.rng
        arrival = ts
        if rng.random() < P_LATE:
            arrival = ts + rng.uniform(30, MAX_LATE_S)
            self.stats["late"] += 1
        self._push(arrival, "EMIT", event)
        if rng.random() < P_DUP:
            self._push(arrival + rng.uniform(1, 90), "EMIT", event)
            self.stats["dup"] += 1

    # ---- boucle principale ----------------------------------------------
    def events(self):
        """Génère indéfiniment des couples (instant_d_arrivée, événement), dans l'ordre d'arrivée."""
        rng = self.rng
        while True:
            ts, _, kind, payload = heapq.heappop(self.heap)
            self.t = ts
            if kind == "EMIT":
                yield ts, payload
            elif kind == "NEW":
                accept = True
                if self.use_profile:
                    h = datetime.fromtimestamp(ts, tz=timezone.utc).hour
                    accept = rng.random() < self.tx_per_s * HOURLY[h] / self.lam_max
                if accept:
                    self._new_tx(ts)
                self._push(ts + rng.expovariate(self.lam_max), "NEW", None)
            elif kind == "LEG":
                k, leg, amount = payload
                self._tx_c(ts, k, leg, amount)


# Nombre moyen d'événements émis par transaction (sert à caler le débit)
EVENTS_PER_TX = 3.0


def load_merchants(path):
    with open(path, encoding="utf-8") as f:
        txt = f.read().strip()
    if txt.startswith("["):
        return json.loads(txt)
    return [json.loads(line) for line in txt.splitlines() if line.strip()]


# --------------------------------------------------------------------------
# Modes
# --------------------------------------------------------------------------
def run_file(args, pop, rng):
    start = datetime.strptime(args.start, "%Y-%m-%d").replace(tzinfo=timezone.utc)
    avg_profile = sum(HOURLY) / 24
    tx_per_s = args.n / EVENTS_PER_TX / (args.days * 86400 * avg_profile)
    sim = Simulator(pop, rng, start.timestamp(), tx_per_s, use_profile=True)
    status = Counter()
    first = last = None
    with open(args.output, "w", encoding="utf-8") as f:
        for i, (arrival, ev) in enumerate(sim.events()):
            if i >= args.n:
                break
            f.write(json.dumps(ev, ensure_ascii=False) + "\n")
            status[ev["status"]] += 1
            first = first or ev["event_time"]
            last = ev["event_time"]
    print(f"{args.n} événements écrits dans {args.output}", file=sys.stderr)
    print(f"  période couverte : {first} -> {last}", file=sys.stderr)
    print(f"  statuts : {dict(status)}", file=sys.stderr)
    print(f"  transactions : {sim.stats['tx']}  (en retard : {sim.stats['late']}, doublons : {sim.stats['dup']})",
          file=sys.stderr)


class KafkaSink:
    def __init__(self, bootstrap, topic):
        self.topic = topic
        try:
            from kafka import KafkaProducer  # kafka-python
            self.kind = "kafka-python"
            try:
                self.p = KafkaProducer(bootstrap_servers=bootstrap.split(","), acks="all", linger_ms=20)
            except Exception as exc:  # NoBrokersAvailable, etc.
                sys.exit(f"Erreur : impossible de joindre Kafka sur {bootstrap} ({exc}). "
                         "Vérifiez --bootstrap (localhost:9092 depuis la machine hôte, "
                         "kafka:9092 depuis un conteneur du même réseau Docker).")
        except ImportError:
            try:
                from confluent_kafka import Producer  # confluent-kafka
            except ImportError:
                sys.exit("Erreur : installez kafka-python (pip install kafka-python) "
                         "ou confluent-kafka, ou utilisez --dry-run.")
            self.kind = "confluent-kafka"
            self.p = Producer({"bootstrap.servers": bootstrap, "acks": "all", "linger.ms": 20})

    def send(self, key, value):
        if self.kind == "kafka-python":
            self.p.send(self.topic, key=key.encode("utf-8"), value=value.encode("utf-8"))
        else:
            while True:
                try:
                    self.p.produce(self.topic, key=key.encode("utf-8"), value=value.encode("utf-8"))
                    break
                except BufferError:
                    self.p.poll(0.5)
            self.p.poll(0)

    def close(self):
        self.p.flush()
        if self.kind == "kafka-python":
            self.p.close()


class StdoutSink:
    def send(self, key, value):
        sys.stdout.write(value + "\n")
        sys.stdout.flush()

    def close(self):
        pass


def run_kafka(args, pop, rng):
    sink = StdoutSink() if args.dry_run else KafkaSink(args.bootstrap, args.topic)
    t0_wall = time.time()
    t0_sim = t0_wall
    tx_per_s = args.rate / EVENTS_PER_TX / args.speed
    # tx_id dérivés de l'heure de lancement : deux lancements successifs ne réutilisent pas les mêmes
    counter = int(t0_wall - 1_700_000_000) * 100
    # Préchauffage : la simulation démarre 20 minutes plus tôt et les événements antérieurs au
    # lancement ne sont pas envoyés. Le flux démarre ainsi « en régime établi ».
    warmup = 1200.0
    sim = Simulator(pop, rng, t0_sim - warmup, tx_per_s, use_profile=False, tx_counter=counter)
    target = "stdout (dry-run)" if args.dry_run else f"{args.bootstrap} / topic {args.topic}"
    print(f"Envoi vers {target} : ~{args.rate} événements/s (Ctrl+C pour arrêter)", file=sys.stderr)

    stop = {"flag": False}
    signal.signal(signal.SIGINT, lambda *_: stop.__setitem__("flag", True))
    signal.signal(signal.SIGTERM, lambda *_: stop.__setitem__("flag", True))

    sent = 0
    status = Counter()
    last_log, last_sent = time.time(), 0
    for arrival, ev in sim.events():
        if stop["flag"]:
            break
        if arrival < t0_sim:  # préchauffage
            continue
        wall_due = t0_wall + (arrival - t0_sim) / args.speed
        delay = wall_due - time.time()
        while delay > 0 and not stop["flag"]:
            time.sleep(min(delay, 0.5))
            delay = wall_due - time.time()
        if stop["flag"]:
            break
        sink.send(ev["tx_id"], json.dumps(ev, ensure_ascii=False))
        sent += 1
        status[ev["status"]] += 1
        now = time.time()
        if now - last_log >= 10:
            print(f"[{iso(now)}] {sent} événements envoyés ({(sent - last_sent) / (now - last_log):.1f}/s)",
                  file=sys.stderr)
            last_log, last_sent = now, sent
        if args.max_events and sent >= args.max_events:
            break
        if args.duration and now - t0_wall >= args.duration:
            break
    sink.close()
    elapsed = max(time.time() - t0_wall, 1e-9)
    print(f"Terminé : {sent} événements en {elapsed:.0f} s ({sent / elapsed:.1f}/s), statuts : {dict(status)}",
          file=sys.stderr)


def main():
    here = os.path.dirname(os.path.abspath(__file__))
    ap = argparse.ArgumentParser(description="Générateur de transactions SahlPay.ma")
    ap.add_argument("--mode", choices=["file", "kafka"], required=True)
    ap.add_argument("--merchants", default=os.path.join(here, "merchants.json"),
                    help="référentiel des commerçants (défaut : merchants.json à côté du script)")
    ap.add_argument("--seed", type=int, default=42, help="graine aléatoire (défaut : 42)")
    g = ap.add_argument_group("mode file")
    g.add_argument("--n", type=int, default=50000, help="nombre d'événements (défaut : 50000)")
    g.add_argument("--output", default="transactions_history.jsonl", help="fichier de sortie")
    g.add_argument("--start", default="2026-11-09", help="premier jour simulé, AAAA-MM-JJ (défaut : 2026-11-09)")
    g.add_argument("--days", type=float, default=7, help="nombre de jours simulés (défaut : 7)")
    g = ap.add_argument_group("mode kafka")
    g.add_argument("--rate", type=float, default=20, help="événements par seconde (défaut : 20)")
    g.add_argument("--bootstrap", default="localhost:9092",
                   help="serveur(s) Kafka (défaut : localhost:9092 ; kafka:9092 depuis un conteneur)")
    g.add_argument("--topic", default="transactions", help="topic Kafka (défaut : transactions)")
    g.add_argument("--speed", type=float, default=1.0,
                   help="accélération du temps simulé (défaut : 1 = temps réel)")
    g.add_argument("--max-events", type=int, default=0, help="arrêt après N événements (0 = sans fin)")
    g.add_argument("--duration", type=float, default=0, help="arrêt après N secondes (0 = sans fin)")
    g.add_argument("--dry-run", action="store_true", help="affiche les événements au lieu de les envoyer")
    args = ap.parse_args()

    pop = Population(load_merchants(args.merchants), args.seed)
    rng = random.Random(args.seed + 1)
    if args.mode == "file":
        run_file(args, pop, rng)
    else:
        run_kafka(args, pop, rng)


if __name__ == "__main__":
    main()

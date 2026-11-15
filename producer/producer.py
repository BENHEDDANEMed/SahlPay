#!/usr/bin/env python3
"""
producer.py - Generateur de transactions SahlPay (projet Ecosysteme Big Data 2).

Simule l'application de paiement SahlPay : chaque transaction produit plusieurs
evenements JSON, un par changement d'etat :
    INITIATED -> AUTHORIZED -> COMPLETED          (cas normal)
    INITIATED -> REJECTED  /  INITIATED -> AUTHORIZED -> REJECTED
    ... -> COMPLETED -> REVERSED                   (annulation, rare)

Cas reels simules volontairement (comme demande par le sujet) :
    - ~5 % d'evenements en retard (jusqu'a 15 min : telephone hors reseau)
    - ~2 % de doublons (meme tx_id et meme status)
    - scenarios de fraude injectes :
        * appareils partages par de nombreux comptes   (shared_device)
        * transferts circulaires A -> B -> C -> A      (circular_transfer)
        * comptes collecteurs recevant beaucoup de petits virements (collector_account)

Utilisation (depuis le conteneur jupyter, dossier /workspace) :
    python3 producer/producer.py --mode file  --n 50000
    python3 producer/producer.py --mode kafka --rate 20
    (depuis le PC Windows : ajouter --bootstrap localhost:9094)

Fichiers produits :
    data/merchants.json               referentiel (300 commercants, 1 objet JSON par ligne)
    data/transactions_history.jsonl   historique (mode file)
    data/fraud_ground_truth.json      liste des scenarios injectes (pour verifier la Partie 6)
"""

import argparse
import heapq
import json
import math
import os
import random
import sys
import time
from datetime import datetime, timedelta, timezone

# ----------------------------------------------------------------------------- referentiel

CITIES = {  # ville : (latitude, longitude, poids dans la population)
    "Casablanca": (33.5731, -7.5898, 28),
    "Rabat":      (34.0209, -6.8416, 14),
    "Marrakech":  (31.6295, -7.9811, 12),
    "Fes":        (34.0181, -5.0078, 10),
    "Tanger":     (35.7595, -5.8340, 10),
    "Agadir":     (30.4278, -9.5981, 8),
    "Meknes":     (33.8935, -5.5473, 6),
    "Oujda":      (34.6814, -1.9086, 5),
    "Kenitra":    (34.2610, -6.5802, 4),
    "Tetouan":    (35.5785, -5.3684, 3),
}

CATEGORIES = {  # categorie : (poids, montant median en MAD, dispersion)
    "épicerie":     (30, 90, 0.7),
    "restauration": (20, 120, 0.6),
    "carburant":    (14, 300, 0.4),
    "télécom":      (14, 50, 0.6),
    "pharmacie":    (10, 150, 0.7),
    "e-commerce":   (12, 450, 1.0),
}

NAME_PARTS = {
    "épicerie":     ["Épicerie", "Hanout", "Supérette", "Mini Market"],
    "restauration": ["Café", "Restaurant", "Snack", "Grill"],
    "carburant":    ["Station", "Station-service", "Carburants"],
    "télécom":      ["Télécom", "Recharge", "Phone Shop"],
    "pharmacie":    ["Pharmacie", "Parapharmacie"],
    "e-commerce":   ["Shop", "Store", "Market Online", "Boutique Web"],
}
NAME_SUFFIX = ["Atlas", "Al Amal", "Annour", "Essalam", "Al Baraka", "Zitoun", "Andalous",
               "Medina", "Oasis", "Riad", "Assafa", "Al Fath", "Yasmine", "Majorelle", "Bouregreg"]


def weighted_choice(rng, mapping, weight_index=None):
    keys = list(mapping)
    weights = [mapping[k][weight_index] if weight_index is not None else mapping[k] for k in keys]
    return rng.choices(keys, weights=weights, k=1)[0]


def build_merchants(rng, n=300):
    merchants = []
    for i in range(1, n + 1):
        cat = weighted_choice(rng, CATEGORIES, 0)
        city = weighted_choice(rng, CITIES, 2)
        lat, lon, _ = CITIES[city]
        merchants.append({
            "merchant_id": f"M-{i:03d}",
            "name": f"{rng.choice(NAME_PARTS[cat])} {rng.choice(NAME_SUFFIX)} {i}",
            "city": city,
            "category": cat,
            "latitude": round(lat + rng.uniform(-0.06, 0.06), 6),
            "longitude": round(lon + rng.uniform(-0.06, 0.06), 6),
        })
    return merchants


def rand_device(rng):
    return "D-" + "".join(rng.choice("0123456789abcdef") for _ in range(6))


# ----------------------------------------------------------------------------- population

class World:
    """Clients, appareils, commercants et scenarios de fraude (deterministes avec --seed)."""

    def __init__(self, rng, n_wallets=3000):
        self.rng = rng
        self.merchants = build_merchants(rng)
        self.merchants_by_city = {}
        for m in self.merchants:
            self.merchants_by_city.setdefault(m["city"], []).append(m)

        # clients normaux : une ville, 1 ou 2 appareils
        self.wallets = []
        for i in range(10001, 10001 + n_wallets):
            city = weighted_choice(rng, CITIES, 2)
            devices = [rand_device(rng) for _ in range(1 if rng.random() < 0.85 else 2)]
            self.wallets.append({"id": f"W-{i}", "city": city, "devices": devices})

        nid = 90001  # identifiants reserves aux comptes des scenarios

        # Scenario 1 : appareils partages par beaucoup de comptes
        self.shared_devices = []
        for k in range(3):
            dev = f"D-sh{k:04d}"
            city = rng.choice(["Casablanca", "Rabat", "Marrakech"])
            members = []
            for _ in range(rng.randint(12, 20)):
                members.append({"id": f"W-{nid}", "city": city, "devices": [dev]})
                nid += 1
            self.shared_devices.append({"device_id": dev, "wallets": [w["id"] for w in members],
                                        "members": members})

        # Scenario 2 : anneaux de transferts circulaires A -> B -> C (-> D) -> A
        self.rings = []
        for k in range(4):
            size = 3 if k < 3 else 4
            city = rng.choice(list(CITIES))
            members = []
            for _ in range(size):
                members.append({"id": f"W-{nid}", "city": city, "devices": [rand_device(rng)]})
                nid += 1
            self.rings.append({"wallets": [w["id"] for w in members], "members": members,
                               "base_amount": rng.choice([1500, 2500, 4000, 6000])})

        # Scenario 3 : comptes collecteurs (beaucoup de petits virements recus)
        self.collectors = []
        for k in range(3):
            city = rng.choice(list(CITIES))
            collector = {"id": f"W-{nid}", "city": city, "devices": [rand_device(rng)]}
            nid += 1
            senders = rng.sample(self.wallets, 60)
            self.collectors.append({"wallet": collector["id"], "member": collector,
                                    "senders": [s["id"] for s in senders], "sender_objs": senders})

    def ground_truth(self):
        return {
            "shared_device": [{"device_id": s["device_id"], "wallets": s["wallets"]} for s in self.shared_devices],
            "circular_transfer": [{"cycle": r["wallets"] + [r["wallets"][0]]} for r in self.rings],
            "collector_account": [{"wallet": c["wallet"], "nb_senders": len(c["senders"])} for c in self.collectors],
        }

    # --- tirages ----------------------------------------------------------------
    def normal_tx(self):
        rng = self.rng
        payer = rng.choice(self.wallets)
        device = rng.choice(payer["devices"])
        if rng.random() < 0.75:  # paiement chez un commercant
            local = self.merchants_by_city.get(payer["city"])
            m = rng.choice(local) if (local and rng.random() < 0.85) else rng.choice(self.merchants)
            _, median, sigma = CATEGORIES[m["category"]]
            amount = rng.lognormvariate(math.log(median), sigma)
            channel = "QR" if (m["category"] != "e-commerce" and rng.random() < 0.8) else "APP"
            return self._tx("P2M", payer["id"], m["merchant_id"], device, m["city"], channel, amount)
        payee = rng.choice(self.wallets)
        while payee["id"] == payer["id"]:
            payee = rng.choice(self.wallets)
        amount = rng.lognormvariate(math.log(250), 0.9)
        channel = "APP" if rng.random() < 0.75 else "USSD"
        return self._tx("P2P", payer["id"], payee["id"], device, payer["city"], channel, amount)

    def fraud_tx_batch(self):
        """Renvoie une petite liste de transactions d'un scenario choisi au hasard."""
        rng = self.rng
        kind = rng.choices(["shared", "ring", "collector"], weights=[45, 15, 40])[0]
        if kind == "shared":
            s = rng.choice(self.shared_devices)
            w = rng.choice(s["members"])
            if rng.random() < 0.7:
                m = rng.choice(self.merchants)
                amount = rng.lognormvariate(math.log(200), 0.6)
                return [self._tx("P2M", w["id"], m["merchant_id"], s["device_id"], m["city"], "APP", amount)]
            other = rng.choice(self.wallets)
            return [self._tx("P2P", w["id"], other["id"], s["device_id"], w["city"], "APP",
                             rng.lognormvariate(math.log(300), 0.7))]
        if kind == "ring":
            r = rng.choice(self.rings)
            members = r["members"]
            amount = r["base_amount"] * rng.uniform(0.95, 1.0)
            txs = []
            for i, a in enumerate(members):
                b = members[(i + 1) % len(members)]
                txs.append(self._tx("P2P", a["id"], b["id"], a["devices"][0], a["city"], "APP", amount))
                amount *= rng.uniform(0.97, 0.995)  # petite "commission" a chaque saut
            return txs
        c = rng.choice(self.collectors)
        sender = rng.choice(c["sender_objs"])
        amount = rng.uniform(10, 49)
        return [self._tx("P2P", sender["id"], c["wallet"], rng.choice(sender["devices"]),
                         sender["city"], rng.choice(["APP", "USSD"]), amount)]

    def _tx(self, typ, payer, payee, device, city, channel, amount):
        return {"type": typ, "payer_wallet": payer, "payee_id": payee, "device_id": device,
                "city": city, "channel": channel, "amount_mad": round(min(max(amount, 5.0), 20000.0), 2)}


# ----------------------------------------------------------------------------- cycle de vie

def lifecycle(rng, tx, tx_id, t0):
    """Liste des evenements (event_time, status) d'une transaction."""
    amount, channel = tx["amount_mad"], tx["channel"]
    p_reject = 0.08 + (0.06 if amount > 2000 else 0) + (0.03 if channel == "USSD" else 0)
    t = t0
    states = [(t, "INITIATED")]
    if rng.random() < p_reject * 0.4:  # refus immediat (solde, limite)
        t += timedelta(seconds=rng.uniform(1, 4))
        states.append((t, "REJECTED"))
    else:
        t += timedelta(seconds=rng.uniform(1, 3))
        states.append((t, "AUTHORIZED"))
        t += timedelta(seconds=rng.uniform(1, 6))
        if rng.random() < p_reject * 0.6:
            states.append((t, "REJECTED"))
        else:
            states.append((t, "COMPLETED"))
            if rng.random() < 0.01:
                t += timedelta(minutes=rng.uniform(2, 60))
                states.append((t, "REVERSED"))
    events = []
    for et, status in states:
        e = {"tx_id": tx_id, **tx, "status": status,
             "event_time": et.strftime("%Y-%m-%dT%H:%M:%SZ")}
        # ordre des champs identique a l'exemple du sujet
        events.append((et, {k: e[k] for k in ["tx_id", "type", "payer_wallet", "payee_id", "device_id",
                                              "city", "channel", "status", "amount_mad", "event_time"]}))
    return events


def arrival_delay(rng, late_rate):
    """Delai entre event_time et l'arrivee dans Kafka (secondes)."""
    if rng.random() < late_rate:
        return rng.uniform(60, 900)       # en retard : 1 a 15 minutes
    return rng.uniform(0.0, 2.0)          # normal : quasi immediat


# ----------------------------------------------------------------------------- modes

def write_reference_files(world, data_dir):
    os.makedirs(data_dir, exist_ok=True)
    with open(os.path.join(data_dir, "merchants.json"), "w", encoding="utf-8") as f:
        for m in world.merchants:
            f.write(json.dumps(m, ensure_ascii=False) + "\n")
    with open(os.path.join(data_dir, "fraud_ground_truth.json"), "w", encoding="utf-8") as f:
        json.dump(world.ground_truth(), f, ensure_ascii=False, indent=2)


def mode_file(args, rng, world):
    end = datetime(2026, 11, 15, tzinfo=timezone.utc)   # date fixe : meme fichier pour tout le trinome
    start = end - timedelta(days=args.days)
    span = (end - start).total_seconds()
    out = []  # (arrival_time, event)
    tx_num = 0
    while len(out) < args.n:
        batch = world.fraud_tx_batch() if rng.random() < args.fraud_rate else [world.normal_tx()]
        t0 = start + timedelta(seconds=rng.uniform(0, span))
        for tx in batch:
            tx_num += 1
            for et, ev in lifecycle(rng, tx, f"TX-{tx_num:08d}", t0):
                arr = et + timedelta(seconds=arrival_delay(rng, args.late_rate))
                out.append((arr, ev))
                if rng.random() < args.dup_rate:  # doublon : meme evenement renvoye
                    out.append((arr + timedelta(seconds=rng.uniform(0.5, 30)), dict(ev)))
            t0 += timedelta(seconds=rng.uniform(5, 120))
    out.sort(key=lambda x: x[0])           # ordre d'arrivee (les retards arrivent apres)
    out = out[:args.n]
    path = os.path.join(args.data_dir, "transactions_history.jsonl")
    with open(path, "w", encoding="utf-8") as f:
        for _, ev in out:
            f.write(json.dumps(ev, ensure_ascii=False) + "\n")
    print(f"[producer] {len(out)} evenements ecrits dans {path} ({tx_num} transactions)")


def mode_kafka(args, rng, world):
    try:
        from kafka import KafkaProducer
    except ImportError:
        sys.exit("kafka-python manquant : pip install kafka-python")
    producer = KafkaProducer(
        bootstrap_servers=args.bootstrap,
        key_serializer=lambda k: k.encode("utf-8"),
        value_serializer=lambda v: json.dumps(v, ensure_ascii=False).encode("utf-8"),
        acks="all", linger_ms=20)

    queue = []          # tas de (heure_envoi, compteur, evenement)
    counter = 0
    tx_num = int(time.time()) % 10_000_000 * 10   # evite de reutiliser des tx_id entre deux lancements
    sent = late = dups = 0
    tx_per_sec = args.rate / 3.0                  # ~3 evenements par transaction
    started = last_report = time.time()
    next_tx = started
    print(f"[producer] envoi vers {args.bootstrap}, topic '{args.topic}', ~{args.rate} evt/s (Ctrl+C pour arreter)")
    try:
        while True:
            now = time.time()
            if args.duration and now - started >= args.duration:
                break
            # 1) creer les nouvelles transactions dues
            while next_tx <= now:
                batch = world.fraud_tx_batch() if rng.random() < args.fraud_rate else [world.normal_tx()]
                t0 = datetime.fromtimestamp(next_tx, timezone.utc)
                for tx in batch:
                    tx_num += 1
                    for et, ev in lifecycle(rng, tx, f"TX-{tx_num:08d}", t0):
                        delay = arrival_delay(rng, args.late_rate)
                        send_at = et.timestamp() + delay
                        counter += 1
                        heapq.heappush(queue, (send_at, counter, ev, delay > 30))
                        if rng.random() < args.dup_rate:
                            counter += 1
                            heapq.heappush(queue, (send_at + rng.uniform(0.5, 30), counter, dict(ev), "dup"))
                next_tx += rng.expovariate(tx_per_sec)
            # 2) envoyer les evenements dont l'heure d'arrivee est passee
            while queue and queue[0][0] <= now:
                _, _, ev, flag = heapq.heappop(queue)
                producer.send(args.topic, key=ev["tx_id"], value=ev)
                sent += 1
                late += flag is True
                dups += flag == "dup"
            if now - last_report >= 10:
                print(f"[producer] {sent} envoyes (dont {late} en retard, {dups} doublons), "
                      f"{len(queue)} en attente")
                last_report = now
            time.sleep(0.02)
    except KeyboardInterrupt:
        pass
    finally:
        producer.flush()
        producer.close()
        print(f"[producer] arret : {sent} evenements envoyes ({late} en retard, {dups} doublons). "
              f"{len(queue)} evenements en attente non envoyes.")


def main():
    p = argparse.ArgumentParser(description="Generateur de transactions SahlPay")
    p.add_argument("--mode", choices=["file", "kafka"], required=True)
    p.add_argument("--n", type=int, default=50000, help="mode file : nombre d'evenements")
    p.add_argument("--days", type=int, default=30, help="mode file : periode couverte (jours)")
    p.add_argument("--rate", type=float, default=20, help="mode kafka : evenements par seconde")
    p.add_argument("--duration", type=float, default=0, help="mode kafka : duree en secondes (0 = sans fin)")
    p.add_argument("--bootstrap", default="kafka:9092", help="localhost:9094 depuis le PC")
    p.add_argument("--topic", default="transactions")
    p.add_argument("--data-dir", default="data")
    p.add_argument("--seed", type=int, default=42, help="meme seed = memes clients, commercants et fraudes")
    p.add_argument("--late-rate", type=float, default=0.05)
    p.add_argument("--dup-rate", type=float, default=0.02)
    p.add_argument("--fraud-rate", type=float, default=0.03, help="part des transactions issues des scenarios")
    args = p.parse_args()

    world = World(random.Random(args.seed))        # population identique pour tout le trinome
    write_reference_files(world, args.data_dir)
    rng = random.Random(args.seed + 1 if args.mode == "file" else None)
    if args.mode == "file":
        mode_file(args, rng, world)
    else:
        mode_kafka(args, rng, world)


if __name__ == "__main__":
    main()

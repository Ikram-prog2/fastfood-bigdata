#!/usr/bin/env python3
"""
producer.py - Générateur de commandes FastFood.ma

Modes :
  --mode file  : écrit un historique JSON Lines (par défaut orders_history.jsonl)
  --mode kafka : publie en continu dans le topic Kafka "orders"

Exemples :
  python producer.py --mode file  --n 50000
  python producer.py --mode kafka --rate 20

Simule volontairement :
  - ~5 % d'événements en retard (event_time jusqu'à 15 min dans le passé)
  - ~2 % de doublons (même order_id et même status)

Dépendance (mode kafka uniquement) : pip install kafka-python
"""
import argparse
import json
import os
import random
import time
from datetime import datetime, timedelta, timezone

CITY_CODE = {"Casablanca": "CAS", "Rabat": "RAB", "Marrakech": "MAR", "Tanger": "TNG"}
CITY_WEIGHTS = {"Casablanca": 0.40, "Rabat": 0.25, "Marrakech": 0.20, "Tanger": 0.15}
COURIERS_PER_CITY = 15
N_CUSTOMERS = 10000

LATE_RATE = 0.05
DUP_RATE = 0.02
MAX_LATE_MIN = 15
P_CREATE = 0.35      # proba de créer une nouvelle commande à chaque tirage
P_CANCEL = 0.08      # proba qu'une commande soit annulée

FMT = "%Y-%m-%dT%H:%M:%SZ"


def load_restaurants(path):
    restos = []
    with open(path, encoding="utf-8") as f:
        for line in f:
            line = line.strip()
            if line:
                restos.append(json.loads(line))
    return restos


class Simulator:
    def __init__(self, restaurants, seed=None):
        self.rnd = random.Random(seed)
        self.restos_by_city = {}
        for r in restaurants:
            self.restos_by_city.setdefault(r["city"], []).append(r)
        self.cities = list(CITY_WEIGHTS.keys())
        self.weights = [CITY_WEIGHTS[c] for c in self.cities]
        self.active = {}      # order_id -> dict (état courant de la commande)
        self.counter = 0

    def _new_order(self):
        rnd = self.rnd
        city = rnd.choices(self.cities, weights=self.weights)[0]
        resto = rnd.choice(self.restos_by_city[city])
        self.counter += 1
        items = rnd.randint(1, 8)
        order = {
            "order_id": f"ORD-{self.counter:07d}",
            "restaurant_id": resto["restaurant_id"],
            "customer_id": f"C-{rnd.randint(1, N_CUSTOMERS):05d}",
            "city": city,
            "status": "CREATED",
            "amount_mad": round(items * rnd.uniform(25, 60), 2),
            "items_count": items,
            "distance_km": round(rnd.uniform(0.5, 10.0), 1),
            "courier_id": f"L-{CITY_CODE[city]}-{rnd.randint(1, COURIERS_PER_CITY):02d}",
            "will_cancel": rnd.random() < P_CANCEL,
        }
        return order

    def next_event(self, now):
        """Retourne (événement dict, liste d'événements à émettre) à l'instant now."""
        rnd = self.rnd
        if not self.active or rnd.random() < P_CREATE:
            order = self._new_order()
            self.active[order["order_id"]] = order
        else:
            oid = rnd.choice(list(self.active.keys()))
            order = self.active[oid]
            if order["status"] == "CREATED":
                if order["will_cancel"]:
                    order["status"] = "CANCELLED"
                else:
                    order["status"] = "PICKED_UP"
            elif order["status"] == "PICKED_UP":
                order["status"] = "DELIVERED"
            if order["status"] in ("DELIVERED", "CANCELLED"):
                self.active.pop(oid, None)

        event_dt = now
        if rnd.random() < LATE_RATE:
            event_dt = now - timedelta(seconds=rnd.randint(60, MAX_LATE_MIN * 60))

        event = {k: v for k, v in order.items() if k != "will_cancel"}
        event["event_time"] = event_dt.strftime(FMT)

        out = [event]
        if rnd.random() < DUP_RATE:
            out.append(dict(event))   # doublon exact
        return out


def run_file(args, restaurants):
    sim = Simulator(restaurants, seed=args.seed)
    end = datetime.now(timezone.utc).replace(microsecond=0)
    start = end - timedelta(days=args.days)
    step = (end - start).total_seconds() / args.n
    written = 0
    now = start
    with open(args.output, "w", encoding="utf-8") as f:
        while written < args.n:
            for ev in sim.next_event(now):
                f.write(json.dumps(ev, ensure_ascii=False) + "\n")
                written += 1
                if written >= args.n:
                    break
            now += timedelta(seconds=step)
    print(f"{written} événements écrits dans {args.output}")


def run_kafka(args, restaurants):
    from kafka import KafkaProducer
    producer = KafkaProducer(
        bootstrap_servers=args.bootstrap,
        value_serializer=lambda v: json.dumps(v, ensure_ascii=False).encode("utf-8"),
        key_serializer=lambda k: k.encode("utf-8"),
    )
    sim = Simulator(restaurants, seed=args.seed)
    interval = 1.0 / args.rate
    sent = 0
    print(f"Publication dans '{args.topic}' à {args.rate} événements/s (Ctrl+C pour arrêter)")
    try:
        while True:
            t0 = time.time()
            now = datetime.now(timezone.utc)
            for ev in sim.next_event(now):
                producer.send(args.topic, key=ev["order_id"], value=ev)
                sent += 1
            if sent % 200 == 0:
                print(f"{sent} événements envoyés")
            sleep = interval - (time.time() - t0)
            if sleep > 0:
                time.sleep(sleep)
    except KeyboardInterrupt:
        pass
    finally:
        producer.flush()
        producer.close()
        print(f"Arrêt. Total envoyé : {sent}")


def main():
    here = os.path.dirname(os.path.abspath(__file__))
    ap = argparse.ArgumentParser(description="Générateur de commandes FastFood.ma")
    ap.add_argument("--mode", choices=["file", "kafka"], required=True)
    ap.add_argument("--n", type=int, default=50000, help="nb d'événements (mode file)")
    ap.add_argument("--rate", type=float, default=20, help="événements/s (mode kafka)")
    ap.add_argument("--days", type=int, default=7, help="période couverte par l'historique (mode file)")
    ap.add_argument("--output", default="orders_history.jsonl")
    ap.add_argument("--restaurants", default=os.path.join(here, "data", "restaurants.json"))
    ap.add_argument("--bootstrap", default="localhost:9094", help="serveur Kafka (listener externe)")
    ap.add_argument("--topic", default="orders")
    ap.add_argument("--seed", type=int, default=None)
    args = ap.parse_args()

    restaurants = load_restaurants(args.restaurants)
    if args.mode == "file":
        run_file(args, restaurants)
    else:
        run_kafka(args, restaurants)


if __name__ == "__main__":
    main()

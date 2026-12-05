#!/usr/bin/env python3
"""UrgenceNet.ma event generator.
  --mode file  : writes N events to a JSONL file (history)
  --mode kafka : publishes events to topic `urgences` at --rate events/s
Simulated time runs --speedup times faster than real time in kafka mode, so a
10-minute window/watermark is visible within seconds.
Simulates: ~5% late events (up to 15 min), ~2% duplicates, transfers, ping-pong
loops, multi-transfer chains and rare cross-group transfers to non-CHU (anomalies)."""
import argparse, heapq, itertools, json, random, time
from datetime import datetime, timedelta, timezone

DEPTS = ["Traumatologie", "Cardiologie", "Pédiatrie", "Neurologie", "Médecine générale", "Chirurgie", "Maternité"]
MEAN_WAIT = {1: 5, 2: 12, 3: 25, 4: 40, 5: 60}
FIELDS = ["visit_id", "patient_id", "facility_id", "city", "status", "priority", "wait_minutes",
          "department", "desk_id", "transfer_to", "event_time"]


class Sim:
    def __init__(self, facilities, seed=42):
        self.r = random.Random(seed)
        self.facs = facilities
        self.w = [f["beds"] for f in facilities]
        self.patients = [f"P-{i:05d}" for i in range(1, 8001)]
        self.n = 0
        self.heap, self.cnt = [], itertools.count()

    def push(self, t, ev):
        heapq.heappush(self.heap, (t, next(self.cnt), ev))

    def pick_dest(self, o):
        r, F = self.r.random(), self.facs
        if r < 0.004:      # anomaly: other group, NOT a CHU
            c = [f for f in F if f["hospital_group"] != o["hospital_group"] and f["type"] != "CHU"]
        elif r < 0.10:     # allowed: other group, CHU
            c = [f for f in F if f["hospital_group"] != o["hospital_group"] and f["type"] == "CHU"]
        else:              # same group, biased toward CHU
            same = [f for f in F if f["hospital_group"] == o["hospital_group"] and f["facility_id"] != o["facility_id"]]
            chu = [f for f in same if f["type"] == "CHU"]
            c = chu if chu and self.r.random() < 0.6 else same
        return self.r.choice(c)

    def new_visit(self, t, patient, fac, depth=0, forced=None):
        r = self.r
        self.n += 1
        base = {"visit_id": f"V-{self.n:07d}", "patient_id": patient, "facility_id": fac["facility_id"], "city": fac["city"]}
        dept, prio = r.choice(DEPTS), r.choices([1, 2, 3, 4, 5], [.05, .15, .35, .30, .15])[0]
        wait = max(3, int(r.expovariate(1 / MEAN_WAIT[prio])))
        t_tri = t + timedelta(minutes=min(r.uniform(1, 8), wait * .8))
        t_care = t + timedelta(minutes=wait)
        t_end = t_care + timedelta(minutes=r.uniform(15, 180))

        def ev(status, ts, **kw):
            d = dict.fromkeys(FIELDS)
            d.update(base, status=status, department=dept, event_time=ts, **kw)
            return d
        self.push(t, ev("ARRIVED", t))
        self.push(t_tri, ev("TRIAGED", t_tri, priority=prio, desk_id=f"T-{fac['city'][:3].upper()}-{r.randint(1, 6):02d}"))
        self.push(t_care, ev("CARE_STARTED", t_care, priority=prio, wait_minutes=wait))
        if forced is not None or r.random() < (0.25 if prio <= 2 else 0.10):
            dest = forced or self.pick_dest(fac)
            self.push(t_end, ev("TRANSFERRED", t_end, priority=prio, transfer_to=dest["facility_id"]))
            if depth < 4 and r.random() < 0.30:           # patient continues at destination
                back = fac if (fac["hospital_group"] == dest["hospital_group"] or fac["type"] == "CHU") and r.random() < 0.35 else None
                self.new_visit(t_end + timedelta(minutes=5), patient, dest, depth + 1, forced=back)
        else:
            self.push(t_end, ev("DISCHARGED", t_end, priority=prio))

    def events(self, start, dt):
        r, clock = self.r, start
        while True:
            clock += timedelta(seconds=r.expovariate(1 / dt))
            if r.random() < 0.25:
                self.new_visit(clock, r.choice(self.patients), r.choices(self.facs, self.w)[0])
            while self.heap and self.heap[0][0] <= clock:
                _, _, e = heapq.heappop(self.heap)
                e = dict(e)
                if r.random() < 0.05:                      # late event (offline tablet)
                    e["event_time"] -= timedelta(seconds=r.uniform(60, 900))
                e["event_time"] = e["event_time"].strftime("%Y-%m-%dT%H:%M:%SZ")
                yield e
                if r.random() < 0.02:                      # duplicate
                    yield e


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--mode", choices=["file", "kafka"], required=True)
    ap.add_argument("--n", type=int, default=50000)
    ap.add_argument("--rate", type=float, default=20)
    ap.add_argument("--speedup", type=float, default=60)
    ap.add_argument("--facilities", default="data/facilities.json")
    ap.add_argument("--out", default="data/urgences_history.jsonl")
    ap.add_argument("--bootstrap", default="localhost:9094")
    ap.add_argument("--topic", default="urgences")
    ap.add_argument("--seed", type=int, default=42)
    a = ap.parse_args()
    facs = [json.loads(l) for l in open(a.facilities, encoding="utf-8") if l.strip()]
    sim = Sim(facs, a.seed)
    if a.mode == "file":
        gen = sim.events(datetime(2026, 11, 1, tzinfo=timezone.utc), dt=45)
        with open(a.out, "w", encoding="utf-8") as f:
            for e in itertools.islice(gen, a.n):
                f.write(json.dumps(e, ensure_ascii=False) + "\n")
        print(f"{a.n} events -> {a.out}")
    else:
        from kafka import KafkaProducer
        p = KafkaProducer(bootstrap_servers=a.bootstrap, key_serializer=str.encode,
                          value_serializer=lambda v: json.dumps(v, ensure_ascii=False).encode())
        gen = sim.events(datetime.now(timezone.utc), dt=a.speedup / a.rate)
        nxt, sent = time.monotonic(), 0
        for e in gen:
            p.send(a.topic, key=e["visit_id"], value=e)
            sent += 1
            nxt += 1 / a.rate
            time.sleep(max(0, nxt - time.monotonic()))
            if sent % 500 == 0:
                print(f"{sent} events sent", flush=True)


if __name__ == "__main__":
    main()

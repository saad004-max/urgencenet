#!/usr/bin/env python3
"""Generates facilities.json (JSON Lines, 40 rows): 10 facilities per city."""
import json, random
random.seed(7)
CITIES = {  # city: (group, lat, lon)
    "Casablanca": ("GHT-Atlantique", 33.5731, -7.5898),
    "Rabat":      ("GHT-Atlantique", 34.0209, -6.8416),
    "Marrakech":  ("GHT-Sud",        31.6295, -7.9811),
    "Tanger":     ("GHT-Nord",       35.7595, -5.8340),
}
KINDS = [("CHU", 1, (600, 1200)), ("HOPITAL_REGIONAL", 2, (250, 500)),
         ("CLINIQUE", 4, (40, 120)), ("CENTRE_SANTE", 3, (10, 30))]
rows, n = [], 0
for city, (grp, lat, lon) in CITIES.items():
    for kind, count, (lo, hi) in KINDS:
        for k in range(1, count + 1):
            n += 1
            rows.append({"facility_id": f"F-{n:03d}", "name": f"{kind.replace('_', ' ').title()} {city} {k}",
                         "city": city, "hospital_group": grp, "type": kind,
                         "beds": random.randint(lo, hi),
                         "latitude": round(lat + random.uniform(-.05, .05), 5),
                         "longitude": round(lon + random.uniform(-.05, .05), 5)})
with open("data/facilities.json", "w") as f:
    for r in rows:
        f.write(json.dumps(r, ensure_ascii=False) + "\n")
print(len(rows), "facilities written")

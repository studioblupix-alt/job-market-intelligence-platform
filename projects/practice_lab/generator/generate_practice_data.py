# Databricks notebook source
# MAGIC %md
# MAGIC # Practice data generator (company dataset with daily CDC files)
# MAGIC
# MAGIC Writes one CSV per table per day into the landing Volume, the way a real source system would deliver them:
# MAGIC
# MAGIC ```
# MAGIC <out_dir>/<table>/<table>_<YYYYMMDD>.csv
# MAGIC ```
# MAGIC
# MAGIC | Table | Day 0 | Every later day | Practice for |
# MAGIC |---|---|---|---|
# MAGIC | customers | full snapshot | new + changed customers (address, mobile, segment) | SCD Type 2, cleaning, dedup |
# MAGIC | products | full snapshot | price changes | SCD Type 2, price history |
# MAGIC | employees | full snapshot | raises, moves, joiners, leavers | recursive CTE, salary questions |
# MAGIC | orders_cdc | INSERT events | INSERT / UPDATE / DELETE events with duplicates and late arrivals | CDC current state, MERGE |
# MAGIC | logins | logins of the day | logins of the day | streaks, sessionization, cohorts |
# MAGIC | security_events | events of the day | failed-login bursts, new devices, password resets | breach detection |
# MAGIC | bookings | bookings | new bookings, some overlapping | overlapping intervals |
# MAGIC
# MAGIC Deterministic: the same `end_date` always produces the same files, so reruns are safe (idempotent).
# MAGIC Standard library only.

# COMMAND ----------

import csv
import os
import random
from datetime import date, datetime, timedelta

SEED = 42
START = date(2026, 11, 1)          # day 0 = the initial snapshot

FIRST = ["Asha", "Ravi", "Meena", "Kiran", "Divya", "Arjun", "Sana", "Vikram", "Priya", "Rahul", "Neha",
         "Karthik", "Isha", "Manoj", "Lata", "Faisal", "Anita", "Suresh", "Pooja", "Dev", "Rina", "Gopal",
         "Tara", "Imran", "Nisha", "Varun", "Zoya", "Harsh", "Leela", "Omar", "Sneha", "Naveen", "Jaya",
         "Aman", "Bela", "Chetan", "Diya", "Eshan", "Farah", "Girish", "Hema", "Ishaan", "Jeevan", "Kavya"]
LAST = ["Sharma", "Iyer", "Nair", "Reddy", "Khan", "Patel", "Menon", "Rao", "Das", "Singh", "Pillai",
        "Gupta", "Joshi", "Bose", "Kulkarni", "Fernandes", "Mehta", "Verma", "Chopra", "Shetty"]
CITIES = [("Chennai", "Tamil Nadu", "600"), ("Bengaluru", "Karnataka", "560"), ("Mumbai", "Maharashtra", "400"),
          ("Hyderabad", "Telangana", "500"), ("Pune", "Maharashtra", "411"), ("Delhi", "Delhi", "110"),
          ("Kochi", "Kerala", "682"), ("Coimbatore", "Tamil Nadu", "641")]
STREETS = ["MG Road", "Anna Salai", "Park Street", "Residency Road", "Linking Road", "Gandhi Nagar",
           "Nehru Street", "Lake View Road", "Station Road", "Temple Street"]
SEGMENTS = ["retail", "premium", "corporate"]
CATEGORIES = {"Electronics": (2000, 60000), "Books": (150, 1500), "Home": (300, 8000),
              "Fashion": (400, 5000), "Grocery": (40, 900), "Sports": (500, 12000)}
DEPARTMENTS = ["Engineering", "Sales", "Finance", "HR", "Support", "Operations"]
DEVICES = ["web", "android", "ios"]
RESOURCES = ["Room A", "Room B", "Room C", "Studio 1", "Studio 2"]
ORDER_FLOW = ["PLACED", "PAID", "SHIPPED", "DELIVERED"]

COLUMNS = {
    "customers": ["customer_id", "full_name", "email", "mobile", "address_line", "city", "state", "pincode",
                  "country", "segment", "signup_date", "updated_at"],
    "products": ["product_id", "product_name", "category", "price", "currency", "updated_at"],
    "employees": ["emp_id", "full_name", "department", "manager_id", "salary", "hire_date", "status", "updated_at"],
    "orders_cdc": ["order_id", "customer_id", "product_id", "quantity", "unit_price", "amount", "status",
                   "op_type", "event_ts", "ingested_at"],
    "logins": ["login_id", "customer_id", "login_ts", "device", "ip_address", "success"],
    "security_events": ["event_id", "customer_id", "event_type", "severity", "event_ts", "details"],
    "bookings": ["booking_id", "customer_id", "resource", "start_ts", "end_ts", "status", "created_at"],
}


def ts(day, rng, start_hour=6, end_hour=23):
    """A random timestamp on the given day."""
    return datetime(day.year, day.month, day.day, rng.randint(start_hour, end_hour - 1),
                    rng.randint(0, 59), rng.randint(0, 59))


def fmt(dt):
    return dt.strftime("%Y-%m-%d %H:%M:%S")


def messy_mobile(rng, digits):
    """Same number, written the many ways real systems store it."""
    style = rng.random()
    if style < 0.4:
        return f"+91 {digits[:5]} {digits[5:]}"
    if style < 0.65:
        return digits
    if style < 0.8:
        return f"0{digits[:5]}-{digits[5:]}"
    if style < 0.95:
        return f"+91-{digits}"
    return ""                                      # missing


def messy_name(rng, name):
    style = rng.random()
    if style < 0.08:
        return f"  {name}  "                        # stray spaces
    if style < 0.14:
        return name.upper()
    if style < 0.18:
        return name.lower()
    return name


class World:
    """Holds the current state of the source system and produces each day's change files."""

    def __init__(self):
        self.rng = random.Random(SEED)
        self.customers, self.products, self.employees, self.orders = {}, {}, {}, {}
        self.next_id = {"customer": 1, "order": 1, "login": 1, "security": 1, "booking": 1, "employee": 1}
        self.late_orders = []                       # events held back to the next day's file

    # ---------- helpers ----------
    def new_id(self, kind, prefix, width):
        n = self.next_id[kind]
        self.next_id[kind] += 1
        return f"{prefix}{n:0{width}d}"

    def make_customer(self, day):
        r = self.rng
        first, last = r.choice(FIRST), r.choice(LAST)
        city, state, pin = r.choice(CITIES)
        cid = self.new_id("customer", "C", 5)
        mobile_digits = str(r.randint(6000000000, 9999999999))
        c = {
            "customer_id": cid,
            "full_name": f"{first} {last}",
            "email": f"{first}.{last}{r.randint(1, 99)}@example.com".lower(),
            "mobile_digits": mobile_digits,
            "address_line": f"{r.randint(1, 250)}, {r.choice(STREETS)}",
            "city": city, "state": state,
            "pincode": f"{pin}{r.randint(1, 99):03d}",
            "country": "IN" if r.random() < 0.92 else r.choice(["SG", "AE", "UK"]),
            "segment": r.choices(SEGMENTS, [0.7, 0.2, 0.1])[0],
            "signup_date": (day - timedelta(days=r.randint(0, 400))).isoformat() if day == START else day.isoformat(),
        }
        self.customers[cid] = c
        return c

    def customer_row(self, c, updated):
        r = self.rng
        email = c["email"].upper() if r.random() < 0.05 else c["email"]
        pincode = "" if r.random() < 0.03 else c["pincode"]
        return {**{k: c[k] for k in COLUMNS["customers"] if k in c},
                "full_name": messy_name(r, c["full_name"]), "email": email,
                "mobile": messy_mobile(r, c["mobile_digits"]), "pincode": pincode,
                "updated_at": fmt(updated)}

    def order_event(self, o, op, event_dt, ingest_dt):
        return {"order_id": o["order_id"], "customer_id": o["customer_id"], "product_id": o["product_id"],
                "quantity": o["quantity"], "unit_price": o["unit_price"],
                "amount": round(o["quantity"] * o["unit_price"], 2), "status": o["status"],
                "op_type": op, "event_ts": fmt(event_dt), "ingested_at": fmt(ingest_dt)}

    # ---------- day 0 ----------
    def snapshot(self, day):
        r = self.rng
        out = {t: [] for t in COLUMNS}
        snap_ts = datetime(day.year, day.month, day.day, 2, 0, 0)

        for _ in range(500):
            out["customers"].append(self.customer_row(self.make_customer(day), snap_ts))
        for dup in r.sample(out["customers"], 6):                      # exact duplicate rows in the extract
            out["customers"].append(dict(dup))

        pid = 1
        for cat, (lo, hi) in CATEGORIES.items():
            for i in range(10):
                p = {"product_id": f"P{pid:03d}", "product_name": f"{cat} item {i + 1}", "category": cat,
                     "price": round(r.uniform(lo, hi), 2), "currency": "INR"}
                self.products[p["product_id"]] = p
                out["products"].append({**p, "updated_at": fmt(snap_ts)})
                pid += 1

        # employees: CEO -> 6 heads -> managers -> staff (4 levels for the recursive CTE)
        def hire(dept, manager, lo, hi):
            eid = self.new_id("employee", "E", 4)
            e = {"emp_id": eid, "full_name": f"{r.choice(FIRST)} {r.choice(LAST)}", "department": dept,
                 "manager_id": manager or "", "salary": r.randrange(lo, hi, 1000),
                 "hire_date": (day - timedelta(days=r.randint(30, 3000))).isoformat(), "status": "ACTIVE"}
            self.employees[eid] = e
            return eid

        ceo = hire("Leadership", None, 400000, 500000)
        for dept in DEPARTMENTS:
            head = hire(dept, ceo, 200000, 300000)
            for _ in range(2):
                mgr = hire(dept, head, 110000, 180000)
                for _ in range(r.randint(3, 6)):
                    hire(dept, mgr, 35000, 100000)
        out["employees"] = [{**e, "updated_at": fmt(snap_ts)} for e in self.employees.values()]

        # orders placed over the previous 30 days, delivered as INSERT events
        for _ in range(1500):
            placed = ts(day - timedelta(days=r.randint(1, 30)), r)
            self.place_order(placed, out, ingest_dt=snap_ts, history=True)

        self.daily_activity(day, out)
        return out

    def place_order(self, placed_dt, out, ingest_dt, history=False):
        r = self.rng
        p = self.products[r.choice(list(self.products))]
        o = {"order_id": self.new_id("order", "O", 6), "customer_id": r.choice(list(self.customers)),
             "product_id": p["product_id"], "quantity": r.randint(1, 4), "unit_price": p["price"],
             "status": "PLACED", "last_event": placed_dt}
        if history:                                   # older orders have moved on already
            o["status"] = r.choice(ORDER_FLOW)
        self.orders[o["order_id"]] = o
        out["orders_cdc"].append(self.order_event(o, "INSERT", placed_dt, ingest_dt))

    # ---------- every later day ----------
    def changes(self, day):
        r = self.rng
        out = {t: [] for t in COLUMNS}
        ingest = lambda dt: dt + timedelta(minutes=r.randint(1, 20))

        # events held back yesterday arrive today, with their ORIGINAL event_ts (out of order)
        for ev in self.late_orders:
            ev["ingested_at"] = fmt(ts(day, r, 1, 5))
            out["orders_cdc"].append(ev)
        self.late_orders = []

        # customers: new sign-ups and changes (full row after the change)
        for _ in range(r.randint(3, 8)):
            t = ts(day, r)
            out["customers"].append(self.customer_row(self.make_customer(day), t))
        for cid in r.sample(list(self.customers), r.randint(6, 12)):
            c = self.customers[cid]
            change = r.choice(["address", "mobile", "segment"])
            if change == "address":
                city, state, pin = r.choice(CITIES)
                c.update(address_line=f"{r.randint(1, 250)}, {r.choice(STREETS)}", city=city, state=state,
                         pincode=f"{pin}{r.randint(1, 99):03d}")
            elif change == "mobile":
                c["mobile_digits"] = str(r.randint(6000000000, 9999999999))
            else:
                c["segment"] = r.choice([s for s in SEGMENTS if s != c["segment"]])
            out["customers"].append(self.customer_row(c, ts(day, r)))

        # products: a few price changes
        for pid in r.sample(list(self.products), r.randint(0, 3)):
            p = self.products[pid]
            p["price"] = round(p["price"] * r.uniform(0.85, 1.2), 2)
            out["products"].append({**p, "updated_at": fmt(ts(day, r))})

        # employees: raises, department moves, joiners and leavers
        staff = [e for e in self.employees.values() if e["status"] == "ACTIVE" and e["manager_id"]]
        for e in r.sample(staff, r.randint(0, 2)):
            if r.random() < 0.7:
                e["salary"] = int(e["salary"] * r.uniform(1.05, 1.15)) // 1000 * 1000
            else:
                e["department"] = r.choice([d for d in DEPARTMENTS if d != e["department"]])
            out["employees"].append({**e, "updated_at": fmt(ts(day, r))})
        if r.random() < 0.3:
            mgr = r.choice([e for e in staff if e["salary"] >= 110000] or staff)
            eid = self.new_id("employee", "E", 4)
            e = {"emp_id": eid, "full_name": f"{r.choice(FIRST)} {r.choice(LAST)}", "department": mgr["department"],
                 "manager_id": mgr["emp_id"], "salary": r.randrange(35000, 90000, 1000),
                 "hire_date": day.isoformat(), "status": "ACTIVE"}
            self.employees[eid] = e
            out["employees"].append({**e, "updated_at": fmt(ts(day, r))})
        if r.random() < 0.15:
            leaver = r.choice([e for e in staff if e["salary"] < 110000])
            leaver["status"] = "LEFT"
            out["employees"].append({**leaver, "updated_at": fmt(ts(day, r))})

        # orders: new orders, status updates, cancellations (deletes), duplicates, late events
        for _ in range(r.randint(60, 100)):
            t = ts(day, r)
            self.place_order(t, out, ingest_dt=ingest(t))
        open_orders = [o for o in self.orders.values() if o["status"] not in ("DELIVERED", "DELETED")]
        for o in r.sample(open_orders, min(len(open_orders), r.randint(30, 50))):
            t = max(ts(day, r), o["last_event"] + timedelta(minutes=5))
            if r.random() < 0.15:
                o["quantity"] = r.randint(1, 4)       # customer changed the quantity
            else:
                o["status"] = ORDER_FLOW[min(ORDER_FLOW.index(o["status"]) + 1, len(ORDER_FLOW) - 1)]
            o["last_event"] = t
            ev = self.order_event(o, "UPDATE", t, ingest(t))
            if r.random() < 0.15:
                self.late_orders.append(ev)            # arrives tomorrow
            else:
                out["orders_cdc"].append(ev)
        cancellable = [o for o in self.orders.values() if o["status"] in ("PLACED", "PAID")]
        for o in r.sample(cancellable, min(len(cancellable), r.randint(3, 8))):
            t = max(ts(day, r), o["last_event"] + timedelta(minutes=5))
            o["status"], o["last_event"] = "DELETED", t
            out["orders_cdc"].append(self.order_event(o, "DELETE", t, ingest(t)))
        for dup in r.sample(out["orders_cdc"], max(1, len(out["orders_cdc"]) // 30)):
            again = dict(dup)
            again["ingested_at"] = fmt(datetime.fromisoformat(dup["ingested_at"]) + timedelta(minutes=r.randint(1, 30)))
            out["orders_cdc"].append(again)            # same event delivered twice

        self.daily_activity(day, out)
        return out

    def daily_activity(self, day, out):
        r = self.rng
        active = r.sample(list(self.customers), int(len(self.customers) * r.uniform(0.18, 0.28)))
        for cid in active:
            device = r.choice(DEVICES)
            for _ in range(r.choices([1, 2, 3], [0.7, 0.22, 0.08])[0]):
                t = ts(day, r)
                out["logins"].append({"login_id": self.new_id("login", "L", 7), "customer_id": cid,
                                      "login_ts": fmt(t), "device": device,
                                      "ip_address": f"49.{r.randint(32, 47)}.{r.randint(0, 255)}.{r.randint(1, 254)}",
                                      "success": "true" if r.random() > 0.04 else "false"})
                if r.random() < 0.35:                 # a second login minutes later: same session
                    t2 = t + timedelta(minutes=r.randint(2, 25))
                    out["logins"].append({"login_id": self.new_id("login", "L", 7), "customer_id": cid,
                                          "login_ts": fmt(t2), "device": device,
                                          "ip_address": out["logins"][-1]["ip_address"], "success": "true"})

        # a few brute-force bursts: many failures in minutes, then sometimes a success (possible breach)
        for cid in r.sample(list(self.customers), r.randint(1, 3)):
            t = ts(day, r)
            ip = f"185.{r.randint(0, 255)}.{r.randint(0, 255)}.{r.randint(1, 254)}"
            fails = r.randint(5, 12)
            for k in range(fails):
                out["logins"].append({"login_id": self.new_id("login", "L", 7), "customer_id": cid,
                                      "login_ts": fmt(t + timedelta(seconds=20 * k)), "device": "web",
                                      "ip_address": ip, "success": "false"})
            breached = r.random() < 0.4
            if breached:
                out["logins"].append({"login_id": self.new_id("login", "L", 7), "customer_id": cid,
                                      "login_ts": fmt(t + timedelta(seconds=20 * fails + 15)), "device": "web",
                                      "ip_address": ip, "success": "true"})
            out["security_events"].append({
                "event_id": self.new_id("security", "S", 6), "customer_id": cid,
                "event_type": "BRUTE_FORCE_SUCCESS" if breached else "BRUTE_FORCE_BLOCKED",
                "severity": "CRITICAL" if breached else "HIGH",
                "event_ts": fmt(t + timedelta(seconds=20 * fails + 30)),
                "details": f"{fails} failed logins from {ip}"})
        for cid in r.sample(list(self.customers), r.randint(2, 6)):
            kind = r.choice(["NEW_DEVICE", "PASSWORD_RESET", "MFA_DISABLED"])
            out["security_events"].append({
                "event_id": self.new_id("security", "S", 6), "customer_id": cid, "event_type": kind,
                "severity": {"NEW_DEVICE": "LOW", "PASSWORD_RESET": "MEDIUM", "MFA_DISABLED": "HIGH"}[kind],
                "event_ts": fmt(ts(day, r)), "details": ""})

        # bookings: each resource is booked back to back without clashes; about 1 in 12 bookings
        # slips through the system and overlaps the previous one (the bug to find)
        opening = datetime(day.year, day.month, day.day, 8, 0)
        for res in RESOURCES:
            free_from, last_start = opening, None
            for _ in range(r.randint(3, 5)):
                if last_start and r.random() < 0.08:
                    start = last_start + timedelta(minutes=r.choice([15, 30, 45]))      # overlap
                else:
                    start = free_from + timedelta(minutes=r.choice([0, 30, 60, 90]))
                end = start + timedelta(hours=r.randint(1, 2))
                if end.hour > 21:
                    break
                out["bookings"].append({
                    "booking_id": self.new_id("booking", "B", 6), "customer_id": r.choice(list(self.customers)),
                    "resource": res, "start_ts": fmt(start), "end_ts": fmt(end),
                    "status": "CONFIRMED" if r.random() > 0.08 else "CANCELLED",
                    "created_at": fmt(start - timedelta(days=r.randint(0, 5), hours=r.randint(1, 8)))})
                free_from, last_start = max(free_from, end), start


def write_day(out_dir, day, tables):
    stamp = day.strftime("%Y%m%d")
    for table, rows in tables.items():
        if not rows:
            continue
        folder = os.path.join(out_dir, table)
        os.makedirs(folder, exist_ok=True)
        path = os.path.join(folder, f"{table}_{stamp}.csv")
        with open(path, "w", newline="", encoding="utf-8") as fh:
            w = csv.DictWriter(fh, fieldnames=COLUMNS[table], extrasaction="ignore")
            w.writeheader()
            w.writerows(rows)


def generate(out_dir, end_date, write_from=None):
    """Simulate day 0 .. end_date; write the files for write_from .. end_date (default: all days)."""
    write_from = write_from or START
    world, counts = World(), {}
    day = START
    while day <= end_date:
        tables = world.snapshot(day) if day == START else world.changes(day)
        if day >= write_from:
            write_day(out_dir, day, tables)
            counts[day.isoformat()] = {t: len(v) for t, v in tables.items()}
        day += timedelta(days=1)
    return counts

# COMMAND ----------

# MAGIC %md
# MAGIC ## Run
# MAGIC - **backfill**: writes every day from 2026-11-01 to `end_date` (first run).
# MAGIC - **daily**: writes only `end_date` (schedule this every morning to simulate a live source).

# COMMAND ----------

if __name__ == "__main__" and "dbutils" in globals():
    dbutils.widgets.text("out_dir", "/Volumes/dev/lz_raw/inbound/practice")
    dbutils.widgets.text("end_date", date.today().isoformat())
    dbutils.widgets.dropdown("mode", "daily", ["daily", "backfill"])
    out_dir = dbutils.widgets.get("out_dir")
    end_date = date.fromisoformat(dbutils.widgets.get("end_date"))
    mode = dbutils.widgets.get("mode")
    counts = generate(out_dir, end_date, write_from=None if mode == "backfill" else end_date)
    for d, c in counts.items():
        print(d, c)
elif __name__ == "__main__":
    import argparse
    p = argparse.ArgumentParser()
    p.add_argument("--out", required=True)
    p.add_argument("--end", default=date.today().isoformat())
    p.add_argument("--mode", default="backfill", choices=["daily", "backfill"])
    a = p.parse_args()
    end = date.fromisoformat(a.end)
    for d, c in generate(a.out, end, None if a.mode == "backfill" else end).items():
        print(d, c)

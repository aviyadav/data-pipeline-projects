#!/usr/bin/env python3
"""Generate a large random-but-consistent sales CSV in parallel part files.

Each worker writes an independent part file; parts are then concatenated in
order into a single CSV. Only one header line is emitted (by part 0).

Invariants enforced per row:
    Gross_Sales     = Units_Sold * Unit_Price
    Discount_Amount = Gross_Sales * Discount_Pct / 100
    Net_Sales       = Gross_Sales - Discount_Amount
    COGS            = Units_Sold * Unit_Cost
    Profit          = Net_Sales - COGS
"""

from __future__ import annotations

import argparse
import datetime as dt
import multiprocessing as mp
import os
import random
import sys
import time

COLUMNS = [
    "Order_ID",
    "Order_Date",
    "Ship_Date",
    "Customer_ID",
    "Customer_Segment",
    "Region",
    "Country",
    "Channel",
    "Product_Category",
    "Product_Name",
    "Sales_Rep",
    "Payment_Method",
    "Currency",
    "Units_Sold",
    "Unit_Price",
    "Discount_Pct",
    "Gross_Sales",
    "Discount_Amount",
    "Net_Sales",
    "Unit_Cost",
    "COGS",
    "Profit",
    "Order_Status",
]

# (region, currency, [countries])
GEO = [
    ("North America", "USD", ["United States", "Canada", "Mexico"]),
    ("Europe", "EUR", ["Germany", "France", "United Kingdom", "Spain", "Netherlands"]),
    ("APAC", "JPY", ["Japan", "Australia", "India", "Singapore", "South Korea"]),
    ("LATAM", "BRL", ["Brazil", "Argentina", "Chile", "Colombia"]),
    ("MEA", "AED", ["United Arab Emirates", "South Africa", "Saudi Arabia", "Kenya"]),
]

# category -> (product names, low price, high price)
CATALOG = {
    "Laptops": (["UltraBook 14", "ProBook 15", "GamerX 17", "AirSlim 13"], 549.0, 2_499.0),
    "Smartphones": (["Nova 5", "Nova 5 Pro", "Edge 12", "Flare Mini"], 149.0, 1_399.0),
    "Monitors": (["ViewMax 24", "ViewMax 27", "CurvePro 34"], 119.0, 999.0),
    "Accessories": (["Wireless Mouse", "USB-C Hub", "Mech Keyboard", "Laptop Sleeve"], 9.99, 189.0),
    "Software": (["Analytics Suite", "Security Suite", "Design Studio"], 49.0, 1_299.0),
    "Cloud Services": (["Compute Small", "Compute Large", "Object Storage", "Managed DB"], 5.0, 899.0),
    "Office Furniture": (["Standing Desk", "Ergo Chair", "Monitor Arm"], 39.0, 1_199.0),
    "Networking": (["Mesh Router", "24-Port Switch", "WiFi Extender"], 29.0, 749.0),
}

SEGMENTS = ["Consumer", "SMB", "Enterprise", "Government"]
SEGMENT_W = [55, 25, 15, 5]

CHANNELS = ["Online", "Retail", "Partner", "Wholesale"]
CHANNEL_W = [50, 25, 15, 10]

PAYMENTS = ["Credit Card", "Bank Transfer", "PayPal", "Invoice", "Debit Card"]
PAYMENT_W = [45, 20, 15, 12, 8]

STATUSES = ["Completed", "Shipped", "Pending", "Cancelled", "Returned"]
STATUS_W = [78, 12, 5, 3, 2]

DISCOUNTS = [0.0, 0.0, 0.0, 5.0, 10.0, 10.0, 15.0, 20.0, 25.0, 30.0]

REPS = [
    "A. Sharma", "B. Okafor", "C. Nguyen", "D. Rossi", "E. Muller", "F. Silva",
    "G. Tanaka", "H. Garcia", "I. Novak", "J. Dubois", "K. Ali", "L. Petrov",
    "M. Haddad", "N. Fernandez", "O. Yamamoto", "P. Kowalski", "Q. Mensah",
    "R. Lindqvist", "S. Iqbal", "T. Moreau", "U. Brandt", "V. Chandran",
    "W. Costa", "X. Ivanova", "Y. Sato", "Z. Bekele",
]

CAT_NAMES = list(CATALOG)
CAT_W = [12, 14, 8, 20, 8, 14, 6, 10]

START = dt.date(2023, 1, 1)


def _calendar(days: int) -> list[str]:
    return [(START + dt.timedelta(days=i)).isoformat() for i in range(days)]


def generate_part(args) -> tuple[int, str, int, float, float, int]:
    part_idx, first_seq, nrows, seed, outdir, write_header = args
    rnd = random.Random(seed)

    # local aliases for speed
    ri = rnd.randint
    rc = rnd.choices
    ru = rnd.uniform
    rr = round

    days = 1096
    cal = _calendar(days + 8)

    geo = GEO
    cats = CAT_NAMES
    catw = CAT_W
    cat_lo = [CATALOG[c][1] for c in cats]
    cat_hi = [CATALOG[c][2] for c in cats]

    buf = []
    append = buf.append
    if write_header:
        # Trailing newline is required: rows are appended with "".join(buf).
        buf.append(",".join(COLUMNS) + "\n")

    seq = first_seq
    sum_gross = 0.0
    sum_net = 0.0
    sum_units = 0

    path = os.path.join(outdir, f"part_{part_idx:03d}.csv")
    with open(path, "w", encoding="utf-8", newline="") as fh:
        batch = 50_000
        done = 0
        while done < nrows:
            n = min(batch, nrows - done)
            for _ in range(n):
                region, currency, countries = geo[ri(0, len(geo) - 1)]
                country = countries[ri(0, len(countries) - 1)]

                ci = rc(range(len(cats)), weights=catw)[0]
                cat = cats[ci]
                names = CATALOG[cat][0]
                pname = names[ri(0, len(names) - 1)]

                unit_price = rr(ru(cat_lo[ci], cat_hi[ci]), 2)
                units = int(round(max(1.0, rnd.gauss(6.0, 4.5))))
                if units > 60:
                    units = 60

                d_idx = ri(0, days - 1)
                order_date = cal[d_idx]
                ship_date = cal[d_idx + ri(1, 7)]

                gross = rr(units * unit_price, 2)
                disc_pct = DISCOUNTS[ri(0, len(DISCOUNTS) - 1)]
                disc_amt = rr(gross * disc_pct / 100.0, 2)
                net = rr(gross - disc_amt, 2)
                unit_cost = rr(unit_price * ru(0.40, 0.75), 2)
                cogs = rr(units * unit_cost, 2)
                profit = rr(net - cogs, 2)

                append(
                    f"ORD-{seq:010d},{order_date},{ship_date},"
                    f"CUST-{ri(1, 5_000_000):07d},"
                    f"{rc(SEGMENTS, weights=SEGMENT_W)[0]},"
                    f"{region},{country},"
                    f"{rc(CHANNELS, weights=CHANNEL_W)[0]},"
                    f"{cat},{pname},"
                    f"{REPS[ri(0, len(REPS) - 1)]},"
                    f"{rc(PAYMENTS, weights=PAYMENT_W)[0]},"
                    f"{currency},{units},{unit_price:.2f},{disc_pct:.2f},"
                    f"{gross:.2f},{disc_amt:.2f},{net:.2f},"
                    f"{unit_cost:.2f},{cogs:.2f},{profit:.2f},"
                    f"{rc(STATUSES, weights=STATUS_W)[0]}\n"
                )
                seq += 1
                sum_gross += gross
                sum_net += net
                sum_units += units

            fh.write("".join(buf))
            buf.clear()
            append = buf.append
            done += n

    return part_idx, path, seq - first_seq, sum_gross, sum_net, sum_units


def main() -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("--rows", type=int, default=1_000)
    ap.add_argument("--workers", type=int, default=min(16, os.cpu_count() or 4))
    ap.add_argument("--out", default="data/sales.csv")
    ap.add_argument("--seed", type=int, default=20261128)
    ap.add_argument("--keep-parts", action="store_true")
    a = ap.parse_args()

    outdir = os.path.dirname(os.path.abspath(a.out))
    os.makedirs(outdir, exist_ok=True)
    staging = os.path.join(outdir, "_parts")
    os.makedirs(staging, exist_ok=True)

    workers = max(1, min(a.workers, a.rows))
    base, rem = divmod(a.rows, workers)
    jobs = []
    first = 1
    for i in range(workers):
        n = base + (1 if i < rem else 0)
        jobs.append((i, first, n, a.seed + i * 7919, staging, i == 0))
        first += n

    t0 = time.time()
    totals = [0.0, 0.0]
    units_total = 0
    rows_total = 0
    with mp.Pool(processes=workers) as pool:
        for idx, path, n, g, nts, u in pool.imap_unordered(generate_part, jobs):
            rows_total += n
            totals[0] += g
            totals[1] += nts
            units_total += u
            print(f"[part {idx:03d}] {n:,} rows -> {path}  ({time.time()-t0:,.1f}s)", flush=True)

    # Concatenate parts in order into the final CSV.
    print("concatenating parts...", flush=True)
    with open(a.out, "wb") as out:
        for i in range(workers):
            p = os.path.join(staging, f"part_{i:03d}.csv")
            with open(p, "rb") as src:
                while True:
                    chunk = src.read(8 << 20)
                    if not chunk:
                        break
                    out.write(chunk)
            if not a.keep_parts:
                os.remove(p)
    if not a.keep_parts:
        try:
            os.rmdir(staging)
        except OSError:
            pass

    size = os.path.getsize(a.out)
    dt_s = time.time() - t0
    print(
        f"done: {a.out} | rows={rows_total:,} | bytes={size:,} "
        f"({size/2**30:.2f} GiB) | {dt_s:,.1f}s | {rows_total/dt_s:,.0f} rows/s",
        flush=True,
    )
    print(
        f"totals: gross={totals[0]:,.2f} net={totals[1]:,.2f} units={units_total:,}",
        flush=True,
    )
    return 0


if __name__ == "__main__":
    sys.exit(main())

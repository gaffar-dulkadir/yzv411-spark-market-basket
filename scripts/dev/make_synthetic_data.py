"""
Generate a small synthetic dataset with exactly the layout of the real one:

    <out>/raw/instacart/{orders, order_products__prior, order_products__train,
                         products, aisles, departments}.csv
    <out>/raw/amazon/amazon_grocery_reviews.csv

It is NOT a substitute for the real data; it exists so that the whole pipeline
can be run end to end in minutes (scripts/dev/smoke_test.sh) without Kaggle
credentials or 1.4 GiB of downloads. The generator plants the patterns the
pipeline looks for: popular products (a "Banana"), re-orders of personal
favourites, a few strongly associated pairs, organic products, heavy and light
users, duplicate Amazon ratings and a handful of malformed rows.

Usage: python scripts/dev/make_synthetic_data.py <out_dir> [n_users]
"""

import csv
import random
import sys
from pathlib import Path

SEED = 7
N_AISLES, N_DEPTS, N_PRODUCTS = 24, 6, 400
ASSOCIATED = [("Organic Cilantro", "Limes"), ("Organic Garlic", "Organic Yellow Onion"),
              ("Organic Lemon", "Organic Hass Avocado"), ("Pasta, Whole Wheat", "Marinara Sauce")]


def main(out: Path, n_users: int):
    rnd = random.Random(SEED)
    ic, az = out / "raw" / "instacart", out / "raw" / "amazon"
    ic.mkdir(parents=True, exist_ok=True)
    az.mkdir(parents=True, exist_ok=True)

    # ---------------- lookup tables ----------------
    with open(ic / "departments.csv", "w", newline="") as f:
        w = csv.writer(f)
        w.writerow(["department_id", "department"])
        w.writerows([(d, f"department {d}") for d in range(1, N_DEPTS + 1)])
    with open(ic / "aisles.csv", "w", newline="") as f:
        w = csv.writer(f)
        w.writerow(["aisle_id", "aisle"])
        w.writerows([(a, f"aisle {a}") for a in range(1, N_AISLES + 1)])

    named = ["Banana", "Bag of Organic Bananas", "Organic Strawberries", "Organic Baby Spinach"]
    named += [p for pair in ASSOCIATED for p in pair]
    names = named + [f"{'Organic ' if i % 3 == 0 else ''}Product {i}" for i in range(len(named) + 1, N_PRODUCTS + 1)]
    products = list(range(1, N_PRODUCTS + 1))
    pid = {n: i + 1 for i, n in enumerate(names)}
    with open(ic / "products.csv", "w", newline="") as f:
        w = csv.writer(f)   # csv quotes "Pasta, Whole Wheat" like the real file does
        w.writerow(["product_id", "product_name", "aisle_id", "department_id"])
        for p, n in zip(products, names):
            w.writerow([p, n, 1 + (p * 7) % N_AISLES, 1 + (p * 5) % N_DEPTS])

    # Zipf-like popularity: product k has weight 1 / k
    weights = [1.0 / k for k in products]
    weights[0] *= 6          # Banana is in a large share of baskets

    # ---------------- orders ----------------
    orders, prior_lines, train_lines = [], [], []
    order_id = 0
    for user in range(1, n_users + 1):
        n_orders = rnd.choice([3, 4, 5, 6, 8, 12, 20]) if user % 10 else rnd.randint(25, 40)   # some heavy users
        favourites = rnd.choices(products, weights=weights, k=rnd.randint(3, 8))
        bought = set()
        for number in range(1, n_orders + 1):
            order_id += 1
            eval_set = "train" if number == n_orders else "prior"
            days = "" if number == 1 else rnd.randint(1, 30)
            orders.append([order_id, user, eval_set, number, rnd.randint(0, 6), rnd.randint(7, 22), days])
            basket = set(rnd.sample(favourites, k=min(len(favourites), rnd.randint(1, 4))))
            basket |= set(rnd.choices(products, weights=weights, k=rnd.randint(2, 9)))
            for a, b in ASSOCIATED:
                if pid[a] in basket and rnd.random() < 0.7:
                    basket.add(pid[b])
            target = train_lines if eval_set == "train" else prior_lines
            for pos, p in enumerate(sorted(basket, key=lambda _: rnd.random()), start=1):
                target.append([order_id, p, pos, 1 if p in bought else 0])
            bought |= basket

    with open(ic / "orders.csv", "w", newline="") as f:
        w = csv.writer(f)
        w.writerow(["order_id", "user_id", "eval_set", "order_number", "order_dow", "order_hour_of_day",
                    "days_since_prior_order"])
        w.writerows(orders)
    for name, lines in [("order_products__prior.csv", prior_lines), ("order_products__train.csv", train_lines)]:
        with open(ic / name, "w", newline="") as f:
            w = csv.writer(f)
            w.writerow(["order_id", "product_id", "add_to_cart_order", "reordered"])
            w.writerows(lines)

    # ---------------- Amazon ratings ----------------
    with open(az / "amazon_grocery_reviews.csv", "w", newline="") as f:
        w = csv.writer(f)
        w.writerow(["user_id", "parent_asin", "rating", "timestamp"])
        items = [f"B{rnd.randrange(10**8):08d}" for _ in range(600)]
        item_w = [1.0 / (k + 1) for k in range(len(items))]
        for u in range(n_users * 3):
            user = f"A{u:07d}XYZ"
            for _ in range(1 if u % 4 else rnd.randint(2, 15)):        # most users rate once (0-core)
                item = rnd.choices(items, weights=item_w)[0]
                rating = rnd.choices([1, 2, 3, 4, 5], weights=[8, 4, 6, 15, 40])[0]
                w.writerow([user, item, f"{rating}.0", 1_600_000_000_000 + rnd.randrange(10**10)])
                if rnd.random() < 0.02:                                 # duplicate rating of the same item
                    w.writerow([user, item, "5.0", 1_600_000_000_000 + rnd.randrange(10**10)])
        w.writerow(["A_BAD_ROW", "B00000000", "abc", "not-a-number"])  # malformed: rating becomes null

    print(f"Synthetic data in {out}: {n_users} users, {len(orders)} orders, "
          f"{len(prior_lines)} prior + {len(train_lines)} train lines")


if __name__ == "__main__":
    main(Path(sys.argv[1]), int(sys.argv[2]) if len(sys.argv) > 2 else 600)

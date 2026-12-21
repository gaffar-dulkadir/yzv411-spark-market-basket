#!/usr/bin/env bash
# Fetch the two raw datasets into data/raw/ and check that the expected files
# exist (review finding Ö7: the data source and file names were undocumented).
#
#   Instacart  - Kaggle dataset psparks/instacart-market-basket-analysis
#                (needs the Kaggle CLI and ~/.kaggle/kaggle.json)
#   Amazon     - Amazon Reviews 2023, category Grocery_and_Gourmet_Food,
#                "0-core" benchmark, "rating only" CSV
#                (columns: user_id, parent_asin, rating, timestamp)
#                from https://amazon-reviews-2023.github.io/
#                Set AMAZON_CSV_URL to the direct CSV link shown on that page,
#                or place the file manually (see below).
set -euo pipefail

PROJECT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
RAW="$PROJECT_DIR/data/raw"
INSTACART="$RAW/instacart"
AMAZON_CSV="$RAW/amazon/amazon_grocery_reviews.csv"
mkdir -p "$INSTACART" "$RAW/amazon"

# --- Instacart ------------------------------------------------------
if [ ! -f "$INSTACART/orders.csv" ]; then
    if command -v kaggle >/dev/null 2>&1; then
        kaggle datasets download -d psparks/instacart-market-basket-analysis -p "$INSTACART" --unzip
    else
        echo "Kaggle CLI not found. Download https://www.kaggle.com/datasets/psparks/instacart-market-basket-analysis"
        echo "and unzip the CSV files into: $INSTACART"
    fi
fi

# --- Amazon -----------------------------------------------------------
if [ ! -f "$AMAZON_CSV" ]; then
    if [ -n "${AMAZON_CSV_URL:-}" ]; then
        curl -fL "$AMAZON_CSV_URL" -o "$AMAZON_CSV"
    else
        echo "Amazon CSV missing. On https://amazon-reviews-2023.github.io/ download the 0-core"
        echo "'rating only' CSV for Grocery_and_Gourmet_Food and save it as:"
        echo "  $AMAZON_CSV"
        echo "(or re-run with AMAZON_CSV_URL=<direct link>)"
    fi
fi

# --- Verify -------------------------------------------------------------
status=0
for f in orders.csv order_products__prior.csv order_products__train.csv products.csv aisles.csv departments.csv; do
    if [ -f "$INSTACART/$f" ]; then
        printf "  OK  instacart/%-28s %10s lines\n" "$f" "$(wc -l < "$INSTACART/$f")"
    else
        echo "  MISSING instacart/$f"; status=1
    fi
done
if [ -f "$AMAZON_CSV" ]; then
    printf "  OK  amazon/amazon_grocery_reviews.csv   %10s lines | header: %s\n" \
        "$(wc -l < "$AMAZON_CSV")" "$(head -n 1 "$AMAZON_CSV")"
else
    echo "  MISSING amazon/amazon_grocery_reviews.csv"; status=1
fi
# Reference sizes of the original run: Instacart 680.32 MiB, Amazon 778.88 MiB
# (14,081,170 rating rows), 3,421,083 orders, 49,688 products.
exit $status

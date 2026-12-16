"""Deterministic synthetic dataset generator for E-Commerce Analytics.

Generates reproducible CSV (and optional JSON) datasets for customers, products,
and orders with intentional, realistic data-quality anomalies so the PySpark
cleaning and quality-monitoring pipeline can detect, isolate, and report them.
"""

from __future__ import annotations

import json
import random
from datetime import date, timedelta
from pathlib import Path
from typing import Any, Dict, List

import numpy as np
import pandas as pd

from src.utils.config import GENERATED_DATA_DIR, RANDOM_SEED, ensure_directories
from src.utils.logger import get_logger

FIRST_NAMES = [
    "Aarav", "Vivaan", "Aditya", "Vihaan", "Arjun", "Sai", "Reyansh", "Ayaan",
    "Krishna", "Ishaan", "Ananya", "Diya", "Saanvi", "Aadhya", "Pari", "Myra",
    "Anika", "Navya", "Kiara", "Riya", "Rohan", "Kabir", "Meera", "Nisha",
    "Vikram", "Pooja", "Rahul", "Sneha", "Karan", "Tanya", "Siddharth", "Neha",
]

LAST_NAMES = [
    "Sharma", "Verma", "Patel", "Reddy", "Nair", "Gupta", "Iyer", "Mehta",
    "Singh", "Kumar", "Joshi", "Rao", "Das", "Bose", "Kapoor", "Malhotra",
    "Bhat", "Kulkarni", "Choudhary", "Agarwal", "Menon", "Desai", "Sen", "Pillai",
]

LOCATIONS = [
    ("Bengaluru", "Karnataka", "South"),
    ("Hyderabad", "Telangana", "South"),
    ("Chennai", "Tamil Nadu", "South"),
    ("Kochi", "Kerala", "South"),
    ("Mumbai", "Maharashtra", "West"),
    ("Pune", "Maharashtra", "West"),
    ("Ahmedabad", "Gujarat", "West"),
    ("Jaipur", "Rajasthan", "West"),
    ("New Delhi", "Delhi", "North"),
    ("Gurugram", "Haryana", "North"),
    ("Noida", "Uttar Pradesh", "North"),
    ("Chandigarh", "Chandigarh", "North"),
    ("Lucknow", "Uttar Pradesh", "North"),
    ("Kolkata", "West Bengal", "East"),
    ("Bhubaneswar", "Odisha", "East"),
    ("Patna", "Bihar", "East"),
    ("Indore", "Madhya Pradesh", "Central"),
    ("Bhopal", "Madhya Pradesh", "Central"),
    ("Raipur", "Chhattisgarh", "Central"),
]

CATEGORY_CATALOG: Dict[str, Dict[str, Any]] = {
    "Electronics": {
        "variants": ["Electronics", "electronics", "ELECTRONICS", "Elec."],
        "subcategories": ["Smartphones", "Laptops", "Audio", "Wearables", "Accessories"],
        "items": [
            "Wireless Noise-Canceling Headphones", "4K Ultra HD Monitor", "Mechanical Gaming Keyboard",
            "Bluetooth Portable Speaker", "Smart Fitness Watch", "USB-C Multiport Hub",
            "Ergonomic Wireless Mouse", "1080p Webcam Pro", "Portable SSD 1TB", "Fast GaN Charger 65W",
            "True Wireless Earbuds", "Tablet Stand Aluminum", "Smart Home Hub", "Power Bank 20000mAh",
            "LED Desk Ring Light", "Mesh Wi-Fi Router", "Action Camera 4K", "Graphic Drawing Tablet",
        ],
        "price_range": (25.0, 950.0),
    },
    "Fashion": {
        "variants": ["Fashion", "fashion", "FASHION", "Apparel"],
        "subcategories": ["Men's Wear", "Women's Wear", "Footwear", "Bags", "Watches"],
        "items": [
            "Classic Cotton Oxford Shirt", "Slim Fit Chino Trousers", "Running Sneakers Pro",
            "Leather Crossbody Bag", "Denim Trucker Jacket", "Merino Wool Crewneck Sweater",
            "Formal Blazer Tailored", "Canvas Everyday Backpack", "Polarized Aviator Sunglasses",
            "Athleisure Joggers", "Linen Summer Dress", "Waterproof Trench Coat",
            "Minimalist Analog Watch", "Suede Chelsea Boots", "Organic Cotton Hoodie",
        ],
        "price_range": (18.0, 260.0),
    },
    "Home & Kitchen": {
        "variants": ["Home & Kitchen", "home & kitchen", "Home and Kitchen", "home&kitchen"],
        "subcategories": ["Appliances", "Cookware", "Bedding", "Decor", "Storage"],
        "items": [
            "Stainless Steel Espresso Maker", "Non-Stick Cast Iron Skillet", "Air Fryer 5L Digital",
            "Memory Foam Orthopedic Pillow", "Ceramic Dinnerware Set", "HEPA Air Purifier",
            "Electric Kettle Gooseneck", "Bamboo Kitchen Organizer", "Microfiber Sheet Set",
            "Smart LED Floor Lamp", "Vacuum Insulated Flask", "Chef Knife Forged 8-Inch",
            "Robot Vacuum Cleaner", "Aromatherapy Diffuser", "Modular Spice Rack",
        ],
        "price_range": (15.0, 420.0),
    },
    "Beauty & Personal Care": {
        "variants": ["Beauty & Personal Care", "beauty", "Beauty", "Personal Care"],
        "subcategories": ["Skincare", "Haircare", "Grooming", "Fragrance", "Bath & Body"],
        "items": [
            "Vitamin C Brightening Serum", "Hyaluronic Acid Moisturizer", "Ionic Hair Dryer",
            "Electric Sonic Toothbrush", "Beard Trimmer Precision Kit", "Botanical Shampoo & Conditioner",
            "SPF 50 Mineral Sunscreen", "Niacinamide Pore Toner", "Shea Butter Body Lotion",
            "Eau de Parfum Citrus", "Clay Detox Face Mask", "Silk Sleep Eye Mask",
        ],
        "price_range": (12.0, 145.0),
    },
    "Sports & Outdoors": {
        "variants": ["Sports & Outdoors", "sports & outdoors", "Sports", "Outdoors"],
        "subcategories": ["Fitness", "Camping", "Cycling", "Yoga", "Team Sports"],
        "items": [
            "Non-Slip TPE Yoga Mat", "Adjustable Dumbbell Pair", "Insulated Camping Sleeping Bag",
            "Hydration Trail Backpack", "Resistance Bands Set", "Carbon Fiber Trekking Poles",
            "Cycling Helmet Aerodynamic", "Foam Roller Recovery", "2-Person Dome Tent",
            "Stainless Shaker Bottle", "Jump Rope Speed Bearing", "LED Headlamp Rechargeable",
        ],
        "price_range": (14.0, 320.0),
    },
    "Books & Media": {
        "variants": ["Books & Media", "Books", "books"],
        "subcategories": ["Technology", "Business", "Fiction", "Self-Help", "Data Science"],
        "items": [
            "Distributed Systems Architecture", "Python Data Engineering Handbook",
            "Applied Machine Learning Guide", "Modern Spark In Practice",
            "Product Design Principles", "Financial Modeling Fundamentals",
            "Clean Code Craftsmanship", "Cloud Native Patterns",
        ],
        "price_range": (14.0, 85.0),
    },
    "Toys & Games": {
        "variants": ["Toys & Games", "Toys", "toys"],
        "subcategories": ["Board Games", "STEM Kits", "Puzzles", "Building Sets"],
        "items": [
            "Strategy Board Game Edition", "Robotics STEM Starter Kit", "1000-Piece World Map Puzzle",
            "Magnetic Building Tiles 100pc", "Wooden Chess Tournament Set", "Solar System Model Kit",
        ],
        "price_range": (15.0, 120.0),
    },
}

SUPPLIERS = [
    "Apex Global Supply", "NovaTech Distributors", "Zenith Merchandising",
    "Horizon Trade Co.", "Pinnacle Sourcing Ltd", "Vanguard Imports",
    "Meridian Wholesale", "Summit Consumer Goods",
]

PAYMENT_METHODS = ["Credit Card", "Debit Card", "UPI", "Net Banking", "Cash on Delivery", "Wallet"]
PAYMENT_WEIGHTS = [0.28, 0.18, 0.30, 0.10, 0.08, 0.06]

ORDER_STATUSES = ["Completed", "Shipped", "Processing", "Cancelled", "Returned"]
ORDER_STATUS_WEIGHTS = [0.68, 0.12, 0.08, 0.07, 0.05]

SHIPPING_BY_ORDER_STATUS = {
    "Completed": "Delivered",
    "Shipped": "In Transit",
    "Processing": "Pending",
    "Cancelled": "Cancelled",
    "Returned": "Returned",
}


def generate_customers(rng: random.Random, np_rng: np.random.Generator, count: int = 1100) -> List[Dict[str, Any]]:
    """Generate synthetic customer records with intentional quality anomalies."""
    records: List[Dict[str, Any]] = []
    start_date = date(2022, 1, 1)
    end_date = date(2025, 9, 30)
    span_days = (end_date - start_date).days
    genders = ["Female", "Male", "Non-Binary"]

    for i in range(1, count + 1):
        fname = rng.choice(FIRST_NAMES)
        lname = rng.choice(LAST_NAMES)
        city, state, region = rng.choice(LOCATIONS)
        signup = start_date + timedelta(days=int(np_rng.integers(0, span_days)))
        records.append({
            "customer_id": f"CUST-{i:05d}",
            "customer_name": f"{fname} {lname}",
            "email": f"{fname.lower()}.{lname.lower()}.{i}@synthmail.test",
            "age": int(np_rng.integers(19, 68)),
            "gender": rng.choices(genders, weights=[0.47, 0.49, 0.04])[0],
            "city": city,
            "state": state,
            "region": region,
            "signup_date": signup.isoformat(),
        })

    # Inject duplicate customer records
    for dup_idx in [10, 45, 120, 250, 400, 550, 700, 850]:
        records.append(dict(records[dup_idx]))

    # Inject missing values & invalid signup dates / ages
    anomalies = [
        {"customer_id": "CUST-01101", "customer_name": None, "email": "missing.name@synthmail.test", "age": 29, "gender": "Female", "city": "Mumbai", "state": "Maharashtra", "region": "West", "signup_date": "2024-03-15"},
        {"customer_id": "CUST-01102", "customer_name": "Invalid Date User", "email": "bad.date@synthmail.test", "age": 34, "gender": "Male", "city": "Bengaluru", "state": "Karnataka", "region": "South", "signup_date": "2024-13-45"},
        {"customer_id": "CUST-01103", "customer_name": "Missing Region User", "email": "no.region@synthmail.test", "age": 41, "gender": "Female", "city": None, "state": "Delhi", "region": None, "signup_date": "2024-06-10"},
        {"customer_id": "CUST-01104", "customer_name": "Underage Test", "email": "underage@synthmail.test", "age": -5, "gender": "Male", "city": "Pune", "state": "Maharashtra", "region": "West", "signup_date": "2024-01-20"},
        {"customer_id": None, "customer_name": "Null ID Customer", "email": "nullid@synthmail.test", "age": 30, "gender": "Female", "city": "Chennai", "state": "Tamil Nadu", "region": "South", "signup_date": "2024-05-05"},
        {"customer_id": "CUST-01105", "customer_name": "No Email User", "email": None, "age": None, "gender": "Male", "city": "Hyderabad", "state": "Telangana", "region": "South", "signup_date": "not-a-date"},
    ]
    records.extend(anomalies)
    return records


def generate_products(rng: random.Random, np_rng: np.random.Generator, count: int = 120) -> List[Dict[str, Any]]:
    """Generate synthetic product records with inconsistent categories and stock alerts."""
    records: List[Dict[str, Any]] = []
    categories = list(CATEGORY_CATALOG.keys())

    for i in range(1, count + 1):
        cat = categories[(i - 1) % len(categories)]
        meta = CATEGORY_CATALOG[cat]
        subcat = rng.choice(meta["subcategories"])
        base_item = rng.choice(meta["items"])
        variant_tag = rng.choice(["Lite", "Pro", "Max", "2025", "Eco", "Plus", "Studio"])
        low, high = meta["price_range"]
        unit_price = round(float(np_rng.uniform(low, high)), 2)
        margin_factor = float(np_rng.uniform(0.52, 0.78))
        cost_price = round(unit_price * margin_factor, 2)

        # Deliberately include out-of-stock and low-stock products
        if i % 15 == 0:
            stock_qty = 0
        elif i % 7 == 0:
            stock_qty = int(np_rng.integers(1, 14))
        else:
            stock_qty = int(np_rng.integers(20, 350))

        # Inject inconsistent category naming on ~20% of records
        cat_label = rng.choice(meta["variants"]) if i % 5 == 0 else cat

        records.append({
            "product_id": f"PROD-{i:04d}",
            "product_name": f"{base_item} ({variant_tag} #{i})",
            "category": cat_label,
            "subcategory": subcat,
            "unit_price": unit_price,
            "cost_price": cost_price,
            "stock_quantity": stock_qty,
            "supplier": rng.choice(SUPPLIERS),
        })

    # Inject duplicate products
    for dup_idx in [5, 22, 60]:
        records.append(dict(records[dup_idx]))

    # Inject invalid prices and missing values
    records.extend([
        {"product_id": "PROD-0121", "product_name": "Broken Negative Price Item", "category": "electronics", "subcategory": "Audio", "unit_price": -49.99, "cost_price": 20.00, "stock_quantity": 30, "supplier": "Apex Global Supply"},
        {"product_id": "PROD-0122", "product_name": "Zero Price Item", "category": "Fashion", "subcategory": "Bags", "unit_price": 0.0, "cost_price": 10.00, "stock_quantity": 25, "supplier": "NovaTech Distributors"},
        {"product_id": "PROD-0123", "product_name": "Negative Cost Item", "category": "home & kitchen", "subcategory": "Decor", "unit_price": 55.00, "cost_price": -12.00, "stock_quantity": 40, "supplier": "Horizon Trade Co."},
        {"product_id": "PROD-0124", "product_name": "Missing Price Item", "category": "Beauty", "subcategory": "Skincare", "unit_price": None, "cost_price": 15.00, "stock_quantity": 18, "supplier": None},
        {"product_id": None, "product_name": "Null Product ID", "category": "Sports", "subcategory": "Fitness", "unit_price": 39.99, "cost_price": 22.00, "stock_quantity": 12, "supplier": "Vanguard Imports"},
    ])
    return records


def generate_orders(
    rng: random.Random,
    np_rng: np.random.Generator,
    valid_customer_ids: List[str],
    valid_product_ids: List[str],
    count: int = 11500,
) -> List[Dict[str, Any]]:
    """Generate synthetic orders across 2024-2025 with intentional anomalies."""
    records: List[Dict[str, Any]] = []
    start_date = date(2024, 1, 1)
    end_date = date(2025, 12, 31)
    span_days = (end_date - start_date).days

    # Skew customer and product popularity for realistic Pareto distribution
    cust_weights = np_rng.pareto(1.8, size=len(valid_customer_ids)) + 0.2
    cust_weights /= cust_weights.sum()
    prod_weights = np_rng.pareto(1.5, size=len(valid_product_ids)) + 0.3
    prod_weights /= prod_weights.sum()

    chosen_custs = np_rng.choice(valid_customer_ids, size=count, p=cust_weights)
    chosen_prods = np_rng.choice(valid_product_ids, size=count, p=prod_weights)
    day_offsets = np_rng.integers(0, span_days + 1, size=count)

    # Bias holiday quarter (Oct-Dec) slightly higher via extra probability
    discount_choices = [0.0, 5.0, 10.0, 15.0, 20.0, 25.0, 30.0]
    discount_weights = [0.35, 0.20, 0.20, 0.12, 0.08, 0.03, 0.02]

    for i in range(1, count + 1):
        odate = start_date + timedelta(days=int(day_offsets[i - 1]))
        status = rng.choices(ORDER_STATUSES, weights=ORDER_STATUS_WEIGHTS)[0]
        records.append({
            "order_id": f"ORD-{i:06d}",
            "customer_id": str(chosen_custs[i - 1]),
            "product_id": str(chosen_prods[i - 1]),
            "order_date": odate.isoformat(),
            "quantity": int(rng.choices([1, 2, 3, 4, 5, 6], weights=[0.46, 0.26, 0.14, 0.08, 0.04, 0.02])[0]),
            "discount_pct": float(rng.choices(discount_choices, weights=discount_weights)[0]),
            "payment_method": rng.choices(PAYMENT_METHODS, weights=PAYMENT_WEIGHTS)[0],
            "order_status": status,
            "shipping_status": SHIPPING_BY_ORDER_STATUS[status],
        })

    # Inject duplicate orders (~120)
    for dup_i in range(0, 1200, 10):
        records.append(dict(records[dup_i]))

    # Inject intentional quality issues (~420 bad rows)
    anomaly_idx = count + 1
    # 1. Invalid dates (80)
    bad_dates = ["2024-13-01", "2025-02-30", "invalid-date", "2099-05-01", "", None]
    for _ in range(80):
        records.append({
            "order_id": f"ORD-{anomaly_idx:06d}",
            "customer_id": rng.choice(valid_customer_ids),
            "product_id": rng.choice(valid_product_ids),
            "order_date": rng.choice(bad_dates),
            "quantity": 2,
            "discount_pct": 10.0,
            "payment_method": "UPI",
            "order_status": "Completed",
            "shipping_status": "Delivered",
        })
        anomaly_idx += 1

    # 2. Negative or zero quantities (80)
    for _ in range(80):
        records.append({
            "order_id": f"ORD-{anomaly_idx:06d}",
            "customer_id": rng.choice(valid_customer_ids),
            "product_id": rng.choice(valid_product_ids),
            "order_date": "2025-03-14",
            "quantity": rng.choice([-5, -2, -1, 0]),
            "discount_pct": 5.0,
            "payment_method": "Credit Card",
            "order_status": "Completed",
            "shipping_status": "Delivered",
        })
        anomaly_idx += 1

    # 3. Invalid discount percentages (70)
    for _ in range(70):
        records.append({
            "order_id": f"ORD-{anomaly_idx:06d}",
            "customer_id": rng.choice(valid_customer_ids),
            "product_id": rng.choice(valid_product_ids),
            "order_date": "2025-04-22",
            "quantity": 1,
            "discount_pct": rng.choice([-15.0, -5.0, 95.0, 120.0, 150.0]),
            "payment_method": "Debit Card",
            "order_status": "Completed",
            "shipping_status": "Delivered",
        })
        anomaly_idx += 1

    # 4. Unknown customer IDs (70)
    for k in range(70):
        records.append({
            "order_id": f"ORD-{anomaly_idx:06d}",
            "customer_id": f"CUST-99{k:03d}",
            "product_id": rng.choice(valid_product_ids),
            "order_date": "2025-05-11",
            "quantity": 2,
            "discount_pct": 10.0,
            "payment_method": "UPI",
            "order_status": "Completed",
            "shipping_status": "Delivered",
        })
        anomaly_idx += 1

    # 5. Unknown product IDs (70)
    for k in range(70):
        records.append({
            "order_id": f"ORD-{anomaly_idx:06d}",
            "customer_id": rng.choice(valid_customer_ids),
            "product_id": f"PROD-99{k:02d}",
            "order_date": "2025-06-18",
            "quantity": 1,
            "discount_pct": 0.0,
            "payment_method": "Net Banking",
            "order_status": "Completed",
            "shipping_status": "Delivered",
        })
        anomaly_idx += 1

    # 6. Missing critical fields / null order IDs (50)
    for k in range(50):
        records.append({
            "order_id": None if k % 2 == 0 else f"ORD-{anomaly_idx:06d}",
            "customer_id": None if k % 3 == 0 else rng.choice(valid_customer_ids),
            "product_id": rng.choice(valid_product_ids),
            "order_date": "2025-07-09",
            "quantity": None if k % 2 == 1 else 2,
            "discount_pct": 5.0,
            "payment_method": None,
            "order_status": "Completed",
            "shipping_status": "Delivered",
        })
        anomaly_idx += 1

    rng.shuffle(records)
    return records


def generate_all_datasets(output_dir: Path = GENERATED_DATA_DIR, seed: int = RANDOM_SEED) -> Dict[str, int]:
    """Generate customers, products, and orders CSV + JSON datasets deterministically."""
    ensure_directories()
    output_dir.mkdir(parents=True, exist_ok=True)
    logger = get_logger("data_generator")

    rng = random.Random(seed)
    np_rng = np.random.default_rng(seed)

    customers = generate_customers(rng, np_rng, count=1100)
    valid_cust_ids = [c["customer_id"] for c in customers[:1100] if c["customer_id"]]

    products = generate_products(rng, np_rng, count=120)
    valid_prod_ids = [p["product_id"] for p in products[:120] if p["product_id"]]

    orders = generate_orders(rng, np_rng, valid_cust_ids, valid_prod_ids, count=11500)

    datasets = {
        "customers": pd.DataFrame(customers),
        "products": pd.DataFrame(products),
        "orders": pd.DataFrame(orders),
    }

    # Ensure nullable integer columns serialize as clean integers (not "2.0") in CSV
    datasets["customers"]["age"] = pd.array(datasets["customers"]["age"], dtype="Int64")
    datasets["products"]["stock_quantity"] = pd.array(datasets["products"]["stock_quantity"], dtype="Int64")
    datasets["orders"]["quantity"] = pd.array(datasets["orders"]["quantity"], dtype="Int64")

    counts: Dict[str, int] = {}
    for name, df in datasets.items():
        csv_path = output_dir / f"{name}.csv"
        json_path = output_dir / f"{name}.json"
        df.to_csv(csv_path, index=False)
        # Write newline-delimited JSON (Spark native JSON format)
        with open(json_path, "w", encoding="utf-8") as fh:
            for rec in df.astype(object).where(pd.notnull(df), None).to_dict(orient="records"):
                fh.write(json.dumps(rec) + "\n")
        counts[name] = len(df)
        logger.info("Generated %s (%d rows) -> %s & %s", name, len(df), csv_path, json_path)

    return counts


if __name__ == "__main__":
    result = generate_all_datasets()
    print(f"Synthetic datasets generated successfully: {result}")

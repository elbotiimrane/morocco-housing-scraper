import sqlite3
import os
from datetime import datetime

DB_PATH = os.path.join(os.path.dirname(__file__), "listings.db")


def get_conn():
    conn = sqlite3.connect(DB_PATH)
    conn.row_factory = sqlite3.Row
    return conn


def init_db():
    conn = get_conn()
    conn.execute("""
        CREATE TABLE IF NOT EXISTS listings (
            id          TEXT PRIMARY KEY,
            title       TEXT,
            type        TEXT,
            "transaction" TEXT,
            city        TEXT,
            neighborhood TEXT,
            surface     REAL,
            rooms       INTEGER,
            price       INTEGER,
            price_per_sqm INTEGER,
            source      TEXT,
            seller      TEXT,
            url         TEXT,
            scraped_at  TEXT
        )
    """)
    conn.commit()
    conn.close()


def upsert_listing(listing: dict):
    conn = get_conn()
    conn.execute("""
        INSERT OR REPLACE INTO listings
            (id, title, type, "transaction", city, neighborhood,
             surface, rooms, price, price_per_sqm, source, seller, url, scraped_at)
        VALUES
            (:id, :title, :type, :transaction, :city, :neighborhood,
             :surface, :rooms, :price, :price_per_sqm, :source, :seller, :url, :scraped_at)
    """, listing)
    conn.commit()
    conn.close()


def upsert_many(listings: list[dict]):
    if not listings:
        return
    conn = get_conn()
    conn.executemany("""
        INSERT OR REPLACE INTO listings
            (id, title, type, "transaction", city, neighborhood,
             surface, rooms, price, price_per_sqm, source, seller, url, scraped_at)
        VALUES
            (:id, :title, :type, :transaction, :city, :neighborhood,
             :surface, :rooms, :price, :price_per_sqm, :source, :seller, :url, :scraped_at)
    """, listings)
    conn.commit()
    conn.close()


def get_all_listings(city=None, txn=None, prop_type=None, q=None):
    conn = get_conn()
    clauses = []
    params = []
    if city:
        clauses.append("city = ?")
        params.append(city)
    if txn:
        clauses.append('"transaction" = ?')
        params.append(txn)
    if prop_type:
        clauses.append("type = ?")
        params.append(prop_type)
    if q:
        clauses.append("(title LIKE ? OR city LIKE ? OR neighborhood LIKE ?)")
        params += [f"%{q}%", f"%{q}%", f"%{q}%"]
    where = ("WHERE " + " AND ".join(clauses)) if clauses else ""
    rows = conn.execute(f"SELECT * FROM listings {where} ORDER BY scraped_at DESC", params).fetchall()
    conn.close()
    return [dict(r) for r in rows]


def get_stats():
    conn = get_conn()
    total = conn.execute("SELECT COUNT(*) FROM listings").fetchone()[0]
    sales = conn.execute('SELECT COUNT(*) FROM listings WHERE "transaction"=\'Vente\'').fetchone()[0]
    rents = conn.execute('SELECT COUNT(*) FROM listings WHERE "transaction"=\'Location\'').fetchone()[0]
    avg_ppsm = conn.execute(
        'SELECT AVG(price_per_sqm) FROM listings WHERE "transaction"=\'Vente\' AND price_per_sqm > 0'
    ).fetchone()[0]
    cities = conn.execute(
        'SELECT city, COUNT(*) as count, AVG(price_per_sqm) as avg_ppsm '
        'FROM listings WHERE "transaction"=\'Vente\' GROUP BY city ORDER BY avg_ppsm DESC'
    ).fetchall()
    types = conn.execute(
        "SELECT type, COUNT(*) as count FROM listings GROUP BY type ORDER BY count DESC"
    ).fetchall()
    conn.close()
    return {
        "total": total,
        "sales": sales,
        "rents": rents,
        "avg_price_per_sqm": round(avg_ppsm or 0),
        "cities": [dict(r) for r in cities],
        "types": [dict(r) for r in types],
    }


def clear_listings():
    conn = get_conn()
    conn.execute("DELETE FROM listings")
    conn.commit()
    conn.close()


def count_listings():
    conn = get_conn()
    n = conn.execute("SELECT COUNT(*) FROM listings").fetchone()[0]
    conn.close()
    return n

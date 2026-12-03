"""Create the tables in whatever database DATABASE_URL points to (e.g. Neon).

Usage: python setup_db.py
"""

import psycopg

from common import DATABASE_URL

with open("db/init.sql") as f:
    schema = f.read()

with psycopg.connect(DATABASE_URL) as conn:
    conn.execute(schema)
    tables = conn.execute(
        "SELECT table_name FROM information_schema.tables WHERE table_schema = 'public' ORDER BY 1"
    ).fetchall()

print("Tables ready:", ", ".join(t[0] for t in tables))

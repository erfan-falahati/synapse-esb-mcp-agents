"""Independent simulated wallet MCP server. Amounts are integer cents."""
import os
from pathlib import Path
from mcp.server.fastmcp import FastMCP
from storage import transaction, result, valid_id

mcp = FastMCP("festival-payments", log_level="ERROR")
DB = Path(os.environ.get("PAYMENT_DB", Path(__file__).parent / "data/payments.sqlite"))


def init():
    with transaction(DB) as db:
        db.execute("CREATE TABLE IF NOT EXISTS wallet (id INTEGER PRIMARY KEY, balance INTEGER NOT NULL CHECK(balance>=0))")
        db.execute("CREATE TABLE IF NOT EXISTS payments (order_id TEXT PRIMARY KEY, amount INTEGER NOT NULL CHECK(amount>0), status TEXT NOT NULL)")
        db.execute("INSERT OR IGNORE INTO wallet VALUES (1, 10000)")


@mcp.tool()
def charge(order_id: str, amount: int) -> dict:
    """Charge the demo wallet in cents. Replays do not debit twice."""
    if not valid_id(order_id) or amount <= 0 or amount > 1000000:
        return result("invalid")
    with transaction(DB) as db:
        old = db.execute("SELECT * FROM payments WHERE order_id=?", (order_id,)).fetchone()
        if old:
            return result(old["status"] if old["amount"] == amount else "conflict", order_id=order_id)
        changed = db.execute("UPDATE wallet SET balance=balance-? WHERE id=1 AND balance>=?",
                             (amount, amount)).rowcount
        status = "charged" if changed else "declined"
        db.execute("INSERT INTO payments VALUES (?, ?, ?)", (order_id, amount, status))
        return result(status, order_id=order_id)


@mcp.tool()
def refund(order_id: str) -> dict:
    """Refund a successful charge once. Safe to repeat."""
    with transaction(DB) as db:
        row = db.execute("SELECT * FROM payments WHERE order_id=?", (order_id,)).fetchone()
        if not row:
            return result("not_found")
        if row["status"] == "declined":
            return result("conflict")
        if row["status"] == "charged":
            db.execute("UPDATE wallet SET balance=balance+? WHERE id=1", (row["amount"],))
            db.execute("UPDATE payments SET status='refunded' WHERE order_id=?", (order_id,))
        return result("refunded", order_id=order_id)


@mcp.tool()
def payment_status(order_id: str) -> dict:
    """Inspect the payment and remaining wallet balance."""
    with transaction(DB) as db:
        row = db.execute("SELECT * FROM payments WHERE order_id=?", (order_id,)).fetchone()
        balance = db.execute("SELECT balance FROM wallet WHERE id=1").fetchone()[0]
        return result(row["status"] if row else "not_found", balance=balance,
                      amount=row["amount"] if row else 0)


if __name__ == "__main__":
    init()
    mcp.run(transport="stdio")

"""Independent inventory MCP server. stdout is reserved for MCP."""
import os
from pathlib import Path
from mcp.server.fastmcp import FastMCP
from storage import transaction, result, valid_id

mcp = FastMCP("festival-inventory", log_level="ERROR")
DB = Path(os.environ.get("INVENTORY_DB", Path(__file__).parent / "data/inventory.sqlite"))
SKU = "festival-pass"
PRICE = 2500


def init():
    with transaction(DB) as db:
        db.execute("CREATE TABLE IF NOT EXISTS stock (sku TEXT PRIMARY KEY, available INTEGER NOT NULL CHECK(available>=0))")
        db.execute("CREATE TABLE IF NOT EXISTS reservations (order_id TEXT PRIMARY KEY, sku TEXT NOT NULL, quantity INTEGER NOT NULL CHECK(quantity>0), status TEXT NOT NULL)")
        db.execute("INSERT OR IGNORE INTO stock VALUES (?, ?)", (SKU, 20))


@mcp.tool()
def reserve(order_id: str, quantity: int) -> dict:
    """Hold festival passes for an order. Repeated identical requests are idempotent."""
    if not valid_id(order_id) or not 1 <= quantity <= 20:
        return result("invalid", reason="invalid order ID or quantity")
    with transaction(DB) as db:
        old = db.execute("SELECT * FROM reservations WHERE order_id=?", (order_id,)).fetchone()
        if old:
            if old["quantity"] != quantity:
                return result("conflict", reason="quantity differs")
            return result(old["status"], order_id=order_id, amount=quantity * PRICE)
        changed = db.execute("UPDATE stock SET available=available-? WHERE sku=? AND available>=?",
                             (quantity, SKU, quantity)).rowcount
        if not changed:
            return result("unavailable")
        db.execute("INSERT INTO reservations VALUES (?, ?, ?, 'held')", (order_id, SKU, quantity))
        return result("held", order_id=order_id, amount=quantity * PRICE)


@mcp.tool()
def commit(order_id: str) -> dict:
    """Confirm a held reservation after payment."""
    with transaction(DB) as db:
        row = db.execute("SELECT status FROM reservations WHERE order_id=?", (order_id,)).fetchone()
        if not row:
            return result("not_found")
        if row["status"] == "released":
            return result("conflict")
        db.execute("UPDATE reservations SET status='committed' WHERE order_id=?", (order_id,))
        return result("committed", order_id=order_id)


@mcp.tool()
def release(order_id: str) -> dict:
    """Release a hold and restore stock. Safe to repeat."""
    with transaction(DB) as db:
        row = db.execute("SELECT * FROM reservations WHERE order_id=?", (order_id,)).fetchone()
        if not row:
            return result("not_found")
        if row["status"] == "committed":
            return result("conflict")
        if row["status"] == "held":
            db.execute("UPDATE stock SET available=available+? WHERE sku=?", (row["quantity"], row["sku"]))
            db.execute("UPDATE reservations SET status='released' WHERE order_id=?", (order_id,))
        return result("released", order_id=order_id)


@mcp.tool()
def inventory_status(order_id: str) -> dict:
    """Inspect an order and current available pass count."""
    with transaction(DB) as db:
        row = db.execute("SELECT * FROM reservations WHERE order_id=?", (order_id,)).fetchone()
        stock = db.execute("SELECT available FROM stock WHERE sku=?", (SKU,)).fetchone()[0]
        return result(row["status"] if row else "not_found", available=stock,
                      quantity=row["quantity"] if row else 0)


if __name__ == "__main__":
    init()
    mcp.run(transport="stdio")

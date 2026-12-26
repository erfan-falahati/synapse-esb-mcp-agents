"""Small transactional SQLite helpers shared by the independent servers."""
import sqlite3
from contextlib import contextmanager
from pathlib import Path


@contextmanager
def transaction(path):
    path = Path(path)
    path.parent.mkdir(parents=True, exist_ok=True)
    db = sqlite3.connect(path, timeout=10)
    db.row_factory = sqlite3.Row
    try:
        db.execute("PRAGMA foreign_keys=ON")
        db.execute("BEGIN IMMEDIATE")
        yield db
        db.commit()
    except BaseException:
        db.rollback()
        raise
    finally:
        db.close()


def result(status, **fields):
    return {"status": status, **fields}


def valid_id(order_id):
    return bool(order_id and len(order_id) <= 100 and order_id.strip() == order_id)

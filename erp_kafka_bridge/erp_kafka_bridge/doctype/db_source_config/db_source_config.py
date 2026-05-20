import frappe
from frappe.model.document import Document


class DBSourceConfig(Document):

    @frappe.whitelist()
    def test_connection(self):
        try:
            conn = _open_connection(self)
            conn.close()
            frappe.msgprint("Connection successful!", indicator="green", alert=True)
        except Exception as e:
            frappe.throw(f"Connection failed: {e}")


def _open_connection(config_or_doc):
    """Return an open DB connection from a DB Source Config doc or dict."""
    if isinstance(config_or_doc, str):
        doc = frappe.get_doc("DB Source Config", config_or_doc)
    else:
        doc = config_or_doc

    db_type = doc.db_type
    db_name = doc.database_name

    if db_type == "SQLite":
        import sqlite3
        return sqlite3.connect(db_name)

    if db_type == "MySQL":
        import pymysql
        return pymysql.connect(
            host=doc.host or "localhost",
            port=int(doc.port or 3306),
            database=db_name,
            user=doc.username,
            password=doc.get_password("password") or "",
            cursorclass=pymysql.cursors.DictCursor,
        )

    if db_type == "PostgreSQL":
        import psycopg2
        import psycopg2.extras
        return psycopg2.connect(
            host=doc.host or "localhost",
            port=int(doc.port or 5432),
            dbname=db_name,
            user=doc.username,
            password=doc.get_password("password") or "",
        )

    if db_type == "MSSQL":
        import pyodbc
        conn_str = (
            f"DRIVER={{ODBC Driver 17 for SQL Server}};"
            f"SERVER={doc.host or 'localhost'},{doc.port or 1433};"
            f"DATABASE={db_name};"
            f"UID={doc.username};PWD={doc.get_password('password') or ''}"
        )
        return pyodbc.connect(conn_str)

    frappe.throw(f"Unsupported db_type: {db_type}")


def fetch_rows(config_name, source_table, where_clause=None, published_flag_column=None):
    """Fetch unpublished rows from source table. Returns (conn, rows_as_dicts)."""
    doc = frappe.get_doc("DB Source Config", config_name)
    conn = _open_connection(doc)
    sql = f"SELECT * FROM {source_table}"
    conditions = []

    if published_flag_column:
        conditions.append(f"{published_flag_column} = 0 OR {published_flag_column} IS NULL")
    if where_clause:
        conditions.append(f"({where_clause})")
    if conditions:
        sql += " WHERE " + " AND ".join(conditions)

    if doc.db_type == "SQLite":
        conn.row_factory = _sqlite_dict_factory
        rows = conn.execute(sql).fetchall()
    elif doc.db_type == "PostgreSQL":
        import psycopg2.extras
        cur = conn.cursor(cursor_factory=psycopg2.extras.RealDictCursor)
        cur.execute(sql)
        rows = [dict(r) for r in cur.fetchall()]
    else:
        cur = conn.cursor()
        cur.execute(sql)
        rows = cur.fetchall()

    return conn, rows


def mark_published(conn, db_type, source_table, published_flag_column, pk_column, pk_value):
    sql = f"UPDATE {source_table} SET {published_flag_column} = 1 WHERE {pk_column} = ?"
    if db_type in ("MySQL", "PostgreSQL", "MSSQL"):
        sql = sql.replace("?", "%s")
    conn.execute(sql, (pk_value,))
    conn.commit()


def _sqlite_dict_factory(cursor, row):
    return {col[0]: row[idx] for idx, col in enumerate(cursor.description)}

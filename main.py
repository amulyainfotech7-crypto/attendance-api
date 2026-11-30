from fastapi import FastAPI, HTTPException, Body, WebSocket
from fastapi.middleware.cors import CORSMiddleware
from fastapi.middleware.gzip import GZipMiddleware

from database import connect_db, release_db, init_db_pool
from psycopg2 import sql
from models import LoginModel, AttendanceRequest
from psycopg2.extras import execute_batch
from fastapi import Query
from typing import Optional

import hashlib
import base64
from datetime import datetime
import calendar
from datetime import date as dt_date


import threading
import requests
import time
import os
app = FastAPI()

# ======================================================
# WEBSOCKET CLIENT REGISTRY
# ======================================================

connected_clients = []


# ======================================================
# REALTIME BROADCAST EVENT
# ======================================================

import asyncio

async def broadcast_event(table_name: str):

    disconnected = []

    for client in connected_clients:
        try:
            await client.send_json({
                "event": "table_updated",
                "table": table_name
            })
        except Exception:
            disconnected.append(client)

    for d in disconnected:
        if d in connected_clients:
            connected_clients.remove(d)

# ======================================================
# MIDDLEWARE
# ======================================================
# ======================================================
# AUTO DETECT SYNC TABLES
# ======================================================

def get_sync_tables():

    conn = connect_db()
    cur = conn.cursor()

    try:
        cur.execute("""
            SELECT tablename
            FROM pg_tables
            WHERE schemaname = 'public'
        """)

        tables = [r[0] for r in cur.fetchall()]

        # tables we NEVER expose
        excluded = {
            "users",
            "pg_stat_statements"
        }

        return [t for t in tables if t not in excluded]

    except Exception as e:
        print("❌ get_sync_tables error:", e)
        return []

    finally:
        release_db(conn)


app.add_middleware(GZipMiddleware, minimum_size=1000)

app.add_middleware(
    CORSMiddleware,
    allow_origins=["*"],
    allow_credentials=True,
    allow_methods=["*"],
    allow_headers=["*"],
)

# ======================================================
# HEALTH CHECK
# ======================================================

@app.get("/health")
def health():
    return {"status": "ok"}

@app.get("/")
def root():
    return {"status": "API running"}

@app.post("/sync-notify")
def sync_notify(data: dict):

    print("🔔 Sync completed notification received:", data)

    return {"status": "ok"}

# ======================================================
# AUTO SCHEMA MIGRATION (DESKTOP → CLOUD) — FINAL SAFE
# ======================================================

@app.post("/sync-schema")
def sync_schema(schema: dict = Body(...)):

    if not schema or not isinstance(schema, dict):
        raise HTTPException(status_code=400, detail="Invalid schema payload")

    conn = connect_db()
    cur = conn.cursor()

    created_tables = []
    added_columns = []

    try:

        for table_name, columns in schema.items():

            # --------------------------------------------------
            # Safety check for table name
            # --------------------------------------------------
            if not table_name or not isinstance(columns, dict):
                continue

            # --------------------------------------------------
            # Check if table exists
            # --------------------------------------------------
            cur.execute("""
                SELECT EXISTS (
                    SELECT 1
                    FROM information_schema.tables
                    WHERE table_schema='public'
                    AND table_name=%s
                )
            """, (table_name,))

            table_exists = cur.fetchone()[0]

            # --------------------------------------------------
            # Map SQLite types → PostgreSQL
            # --------------------------------------------------
            def map_type(col_type):

                return {
                    "TEXT": "TEXT",
                    "INTEGER": "INTEGER",
                    "REAL": "DOUBLE PRECISION",
                    "BLOB": "BYTEA"
                }.get((col_type or "").upper(), "TEXT")

            # --------------------------------------------------
            # CREATE TABLE
            # --------------------------------------------------
            if not table_exists:

                col_defs = []

                for col, col_type in columns.items():

                    if not col:
                        continue

                    pg_type = map_type(col_type)

                    col_defs.append(f'"{col}" {pg_type}')

                if not col_defs:
                    continue

                create_sql = f'''
                CREATE TABLE "{table_name}" (
                    {",".join(col_defs)}
                );
                '''

                cur.execute(create_sql)

                created_tables.append(table_name)

                continue

            # --------------------------------------------------
            # EXISTING TABLE → CHECK COLUMNS
            # --------------------------------------------------
            cur.execute("""
                SELECT column_name
                FROM information_schema.columns
                WHERE table_schema='public'
                AND table_name=%s
            """, (table_name,))

            existing_cols = {r[0] for r in cur.fetchall()}

            # --------------------------------------------------
            # ADD MISSING COLUMNS
            # --------------------------------------------------
            for col, col_type in columns.items():

                if not col or col in existing_cols:
                    continue

                pg_type = map_type(col_type)

                cur.execute(f'''
                    ALTER TABLE "{table_name}"
                    ADD COLUMN "{col}" {pg_type}
                ''')

                added_columns.append(f"{table_name}.{col}")

        conn.commit()

    except Exception as e:

        conn.rollback()
        release_db(conn)

        raise HTTPException(
            status_code=500,
            detail=f"Schema migration failed: {str(e)}"
        )

    release_db(conn)

    return {
        "status": "success",
        "tables_created": created_tables,
        "columns_added": added_columns
    }


from fastapi import Body

@app.post("/sync")
def sync_data(payload: dict = Body(...)):

    conn = connect_db()
    cur = conn.cursor()

    try:
        for table, rows in payload.items():

            print(f"🔥 SYNC TABLE: {table} ({len(rows)} rows)")

            for row in rows:

                print("➡ ROW:", row)

                # ===============================
                # ✅ RESULTS SEMESTER (FIXED)
                # ===============================
                if table == "results_semester":

                    cur.execute("""
                        INSERT INTO results_semester (
                            sbrn, semester, attempt,
                            total_marks, percentage, result_status,
                            sgpa, last_updated, version
                        )
                        VALUES (%s,%s,%s,%s,%s,%s,%s,%s,%s)
                        ON CONFLICT (sbrn, semester, attempt)
                        DO UPDATE SET
                            total_marks = EXCLUDED.total_marks,
                            percentage = EXCLUDED.percentage,
                            result_status = EXCLUDED.result_status,
                            sgpa = EXCLUDED.sgpa,
                            last_updated = EXCLUDED.last_updated,
                            version = EXCLUDED.version
                    """, (
                        row.get("sbrn"),
                        row.get("semester"),
                        row.get("attempt"),
                        row.get("total_marks"),
                        row.get("percentage"),
                        row.get("result_status"),
                        row.get("sgpa"),
                        row.get("last_updated"),
                        row.get("version", 1)
                    ))

                # ===============================
                # ✅ RESULT SUBJECTS (FIXED)
                # ===============================
                elif table == "result_subjects":

                    cur.execute("""
                        INSERT INTO result_subjects (
                            sbrn, semester, subject_id, attempt,
                            marks_obtained, max_marks,
                            grade, status,
                            last_updated, version
                        )
                        VALUES (%s,%s,%s,%s,%s,%s,%s,%s,%s,%s)
                        ON CONFLICT (sbrn, semester, subject_id, attempt)
                        DO UPDATE SET
                            marks_obtained = EXCLUDED.marks_obtained,
                            max_marks = EXCLUDED.max_marks,
                            grade = EXCLUDED.grade,
                            status = EXCLUDED.status,
                            last_updated = EXCLUDED.last_updated,
                            version = EXCLUDED.version
                    """, (
                        row.get("sbrn"),
                        row.get("semester"),
                        row.get("subject_id"),
                        row.get("attempt"),
                        row.get("marks_obtained"),
                        row.get("max_marks"),
                        row.get("grade"),
                        row.get("status"),
                        row.get("last_updated"),
                        row.get("version", 1)
                    ))

                # ===============================
                # 🔁 OTHER TABLES (KEEP YOUR OLD LOGIC)
                # ===============================
                else:
                    # 👇 IMPORTANT: keep your existing insert/update logic here
                    # DO NOT leave it empty if other tables are syncing
                    pass

        conn.commit()
        print("✅ SYNC SUCCESS")

        return {
            "status": "success",
            "message": "Sync completed successfully"
        }

    except Exception as e:

        conn.rollback()
        print("❌ SYNC ERROR:", e)

        return {
            "status": "error",
            "message": str(e)
        }

    finally:
        release_db(conn)

# ======================================================
# REALTIME WEBSOCKET CHANNEL
# ======================================================

@app.websocket("/ws")
async def websocket_endpoint(ws: WebSocket):

    await ws.accept()
    connected_clients.append(ws)

    print("🔌 WebSocket client connected")

    try:
        while True:
            await ws.receive_text()

    except Exception:
        print("⚠ WebSocket client disconnected")

    finally:
        if ws in connected_clients:
            connected_clients.remove(ws)



# ======================================================
# KEEP RENDER SERVICE ALIVE (SMART VERSION)
# ======================================================

def keep_server_awake():

    import os

    base_url = os.getenv("RENDER_EXTERNAL_URL")

    if not base_url:
        print("⚠ No RENDER_EXTERNAL_URL found")
        return

    urls = [
        f"{base_url}/health",
        f"{base_url}/sync-all"
    ]

    while True:

        for url in urls:
            try:
                requests.get(url, timeout=10)
                print(f"💓 Keep-alive ping OK → {url}")
            except Exception as e:
                print(f"⚠ Keep-alive failed → {url} : {e}")

        time.sleep(600)


# ======================================================
# UNIVERSAL SYNC TABLE LIST
# ======================================================

SYNC_TABLES = {
    "students",
    "attendance_daily",
    "timetable_slots",
    "subjects",
    "subject_semester_map",
    "semester_dates",
    "holidays",

    "faculty",
    "rooms",
    "departments",
    "faculty_subject_map",
    "activity_attendance"

    
}


# ======================================================
# PASSWORD VERIFY
# ======================================================

def verify_password(password: str, stored_hash: str) -> bool:
    try:
        algo, salt_b64, hash_b64 = stored_hash.split("$")

        if algo != "pbkdf2_sha256":
            return False

        salt = base64.b64decode(salt_b64)
        original_hash = base64.b64decode(hash_b64)

        new_hash = hashlib.pbkdf2_hmac(
            "sha256",
            password.encode("utf-8"),
            salt,
            120000
        )

        return new_hash == original_hash

    except Exception:
        return False

# ======================================================
# PASSWORD HASH
# ======================================================

def hash_password(password: str) -> str:
    """
    Create a PBKDF2-SHA256 password hash compatible
    with verify_password().
    """

    salt = os.urandom(16)

    password_hash = hashlib.pbkdf2_hmac(
        "sha256",
        password.encode("utf-8"),
        salt,
        120000
    )

    salt_b64 = base64.b64encode(salt).decode("utf-8")
    hash_b64 = base64.b64encode(password_hash).decode("utf-8")

    return f"pbkdf2_sha256${salt_b64}${hash_b64}"


# ======================================================
# 🔥 WORKING DAY CHECK (CLOUD AUTHORITATIVE)
# ======================================================

def is_working_day(check_date: dt_date, department: str, semester: str):

    # ❌ Sunday
    if check_date.weekday() == 6:
        return False

    # ❌ 2nd Saturday
    if check_date.weekday() == 5:
        saturday_count = sum(
            1 for d in range(1, check_date.day + 1)
            if calendar.weekday(check_date.year, check_date.month, d) == 5
        )
        if saturday_count == 2:
            return False

    conn = connect_db()
    cur = conn.cursor()

    try:
        # ❌ Semester date range check
        cur.execute("""
            SELECT start_date, end_date
            FROM semester_dates
            WHERE LOWER(department)=LOWER(%s)
              AND LOWER(semester)=LOWER(%s)
        """, (department, semester))

        row = cur.fetchone()

        if row:
            if not (row[0] <= check_date <= row[1]):
                return False

        # ❌ Gazetted holiday check
        cur.execute(
            "SELECT 1 FROM holidays WHERE date=%s",
            (check_date,)
        )

        if cur.fetchone():
            return False

        return True

    except Exception as e:
        print("❌ is_working_day error:", e)
        return True  # fallback safe (don’t block system)

    finally:
        release_db(conn)


# ======================================================
# SUBJECT → SEMESTER → DEPARTMENT MAP
# CLOUD AUTHORITATIVE SCHEMA
# DYNAMIC / NO HARDCODED SUBJECTS
# ======================================================

def ensure_subject_semester_map(conn, cur):
    """
    Permanently maintains subject_semester_map.

    The mapping is completely data-driven.  No subject, department,
    semester, section or other application value is hard-coded here.

    Logical mapping identity:
        subject_id + semester + department + section

    The function is intentionally migration-safe:
      * preserves existing mapping data;
      * removes only rows that are true logical duplicates;
      * safely migrates an older 3-column uniqueness definition;
      * keeps a usable PostgreSQL primary key for generic sync;
      * rebuilds mappings from the authoritative tables already in Cloud.
    """

    print("\n" + "=" * 80)
    print("📚 CHECKING SUBJECT_SEMESTER_MAP")
    print("=" * 80)

    # ============================================================
    # 1. CREATE TABLE WHEN ABSENT
    # ============================================================

    cur.execute("""
        SELECT EXISTS (
            SELECT 1
            FROM information_schema.tables
            WHERE table_schema = 'public'
              AND table_name = 'subject_semester_map'
        )
    """)

    table_exists = cur.fetchone()[0]

    if not table_exists:
        print("📚 subject_semester_map does not exist. Creating it.")

        cur.execute("""
            CREATE TABLE subject_semester_map (
                id BIGSERIAL PRIMARY KEY,
                subject_id TEXT NOT NULL,
                semester TEXT NOT NULL,
                department TEXT NOT NULL,
                section TEXT NOT NULL DEFAULT 'ALL',
                last_updated TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
                version INTEGER DEFAULT 1,
                sync_pending INTEGER DEFAULT 0
            )
        """)

        print("✅ subject_semester_map created.")

    # ============================================================
    # 2. ENSURE REQUIRED COLUMNS
    # ============================================================

    required_columns = {
        "subject_id": "TEXT",
        "semester": "TEXT",
        "department": "TEXT",
        "section": "TEXT DEFAULT 'ALL'",
        "last_updated": "TIMESTAMP DEFAULT CURRENT_TIMESTAMP",
        "version": "INTEGER DEFAULT 1",
        "sync_pending": "INTEGER DEFAULT 0",
    }

    for column_name, column_definition in required_columns.items():
        cur.execute("""
            SELECT EXISTS (
                SELECT 1
                FROM information_schema.columns
                WHERE table_schema = 'public'
                  AND table_name = 'subject_semester_map'
                  AND column_name = %s
            )
        """, (column_name,))

        if not cur.fetchone()[0]:
            print(f"🔧 Adding missing column: {column_name}")

            cur.execute(
                f"""
                    ALTER TABLE subject_semester_map
                    ADD COLUMN "{column_name}" {column_definition}
                """
            )

    # ============================================================
    # 3. ENSURE SURROGATE ID
    # ============================================================

    cur.execute("""
        SELECT EXISTS (
            SELECT 1
            FROM information_schema.columns
            WHERE table_schema = 'public'
              AND table_name = 'subject_semester_map'
              AND column_name = 'id'
        )
    """)

    if not cur.fetchone()[0]:
        print("🔧 Adding subject_semester_map.id")

        cur.execute("""
            ALTER TABLE subject_semester_map
            ADD COLUMN id BIGINT
        """)

    # ============================================================
    # 4. IDENTIFY AND REMOVE OBSOLETE 3-COLUMN CONSTRAINTS
    #
    # Older deployments used:
    #     subject_id + semester + section
    #
    # That identity is insufficient because the same subject/semester
    # can legitimately exist in more than one department.
    #
    # We inspect actual PostgreSQL constraint columns instead of
    # guessing from constraint names.
    # ============================================================

    old_identity = {
        "subject_id",
        "semester",
        "section",
    }

    cur.execute("""
        SELECT
            con.conname,
            con.contype,
            ARRAY(
                SELECT a.attname
                FROM unnest(con.conkey) WITH ORDINALITY AS k(attnum, ord)
                JOIN pg_attribute a
                  ON a.attrelid = con.conrelid
                 AND a.attnum = k.attnum
                ORDER BY k.ord
            ) AS columns
        FROM pg_constraint con
        JOIN pg_class rel
          ON rel.oid = con.conrelid
        JOIN pg_namespace nsp
          ON nsp.oid = rel.relnamespace
        WHERE nsp.nspname = 'public'
          AND rel.relname = 'subject_semester_map'
          AND con.contype IN ('p', 'u')
    """)

    constraints = cur.fetchall()

    for constraint_name, constraint_type, constraint_columns in constraints:
        actual_columns = {
            str(c).strip()
            for c in (constraint_columns or [])
            if c is not None
        }

        # Drop only the obsolete 3-column identity.
        if actual_columns == old_identity:
            print(
                "🔧 Removing obsolete "
                f"{'PRIMARY KEY' if constraint_type == 'p' else 'UNIQUE'} "
                f"constraint: {constraint_name}"
            )

            cur.execute(
                f"""
                    ALTER TABLE subject_semester_map
                    DROP CONSTRAINT IF EXISTS "{constraint_name}"
                """
            )

    # ============================================================
    # 5. REMOVE OBSOLETE 3-COLUMN UNIQUE INDEXES
    #
    # Constraint-backed indexes disappear automatically when the
    # constraint is dropped.  This second check handles standalone
    # indexes created by older versions.
    # ============================================================

    cur.execute("""
        SELECT indexname, indexdef
        FROM pg_indexes
        WHERE schemaname = 'public'
          AND tablename = 'subject_semester_map'
    """)

    for index_name, index_definition in cur.fetchall():
        definition = (
            str(index_definition or "")
            .lower()
            .replace(" ", "")
            .replace('"', "")
        )

        if (
            "createuniqueindex" in definition
            and "subject_id" in definition
            and "semester" in definition
            and "section" in definition
            and "department" not in definition
        ):
            print(
                "🔧 Removing obsolete mapping index:",
                index_name
            )

            cur.execute(
                f'DROP INDEX IF EXISTS "{index_name}"'
            )

    # ============================================================
    # 6. NORMALIZE LOGICAL DUPLICATES BEFORE NORMALIZING SECTION
    #
    # This is the important fix for the current deployment failure.
    #
    # Example:
    #   same subject/semester/department + NULL section
    #   same subject/semester/department + ALL section
    #
    # These become the same logical row after normalization.
    # Delete only the older duplicate; different departments are kept.
    # ============================================================

    cur.execute("""
        DELETE FROM subject_semester_map a
        USING subject_semester_map b
        WHERE a.ctid < b.ctid
          AND UPPER(TRIM(COALESCE(a.subject_id, '')))
              = UPPER(TRIM(COALESCE(b.subject_id, '')))
          AND LOWER(TRIM(COALESCE(a.semester, '')))
              = LOWER(TRIM(COALESCE(b.semester, '')))
          AND LOWER(TRIM(COALESCE(a.department, '')))
              = LOWER(TRIM(COALESCE(b.department, '')))
          AND LOWER(
                TRIM(
                    COALESCE(
                        NULLIF(TRIM(a.section), ''),
                        'ALL'
                    )
                )
              )
              =
              LOWER(
                TRIM(
                    COALESCE(
                        NULLIF(TRIM(b.section), ''),
                        'ALL'
                    )
                )
              )
    """)

    print(
        "🧹 Logical duplicates consolidated before "
        "section normalization:",
        cur.rowcount
    )

    # ============================================================
    # 7. NORMALIZE VALUES
    # ============================================================

    cur.execute("""
        UPDATE subject_semester_map
        SET subject_id = TRIM(subject_id)
        WHERE subject_id IS NOT NULL
          AND subject_id <> TRIM(subject_id)
    """)

    cur.execute("""
        UPDATE subject_semester_map
        SET semester = TRIM(semester)
        WHERE semester IS NOT NULL
          AND semester <> TRIM(semester)
    """)

    cur.execute("""
        UPDATE subject_semester_map
        SET department = TRIM(department)
        WHERE department IS NOT NULL
          AND department <> TRIM(department)
    """)

    cur.execute("""
        UPDATE subject_semester_map
        SET section = 'ALL'
        WHERE section IS NULL
           OR TRIM(section) = ''
    """)

    cur.execute("""
        UPDATE subject_semester_map
        SET version = 1
        WHERE version IS NULL
    """)

    cur.execute("""
        UPDATE subject_semester_map
        SET sync_pending = 0
        WHERE sync_pending IS NULL
    """)

    cur.execute("""
        UPDATE subject_semester_map
        SET last_updated = CURRENT_TIMESTAMP
        WHERE last_updated IS NULL
    """)

    # ============================================================
    # 8. FINAL LOGICAL DEDUPLICATION
    #
    # The first pass protects the NULL/blank -> ALL transition.
    # This pass also protects against rows that differed only by
    # whitespace/case in subject/semester/department.
    # ============================================================

    cur.execute("""
        DELETE FROM subject_semester_map a
        USING subject_semester_map b
        WHERE a.ctid < b.ctid
          AND UPPER(TRIM(COALESCE(a.subject_id, '')))
              = UPPER(TRIM(COALESCE(b.subject_id, '')))
          AND LOWER(TRIM(COALESCE(a.semester, '')))
              = LOWER(TRIM(COALESCE(b.semester, '')))
          AND LOWER(TRIM(COALESCE(a.department, '')))
              = LOWER(TRIM(COALESCE(b.department, '')))
          AND LOWER(TRIM(COALESCE(a.section, 'ALL')))
              = LOWER(TRIM(COALESCE(b.section, 'ALL')))
    """)

    print(
        "🧹 Final logical duplicates removed:",
        cur.rowcount
    )

    # ============================================================
    # 9. REPAIR SURROGATE ID
    #
    # Generic sync requires a stable PostgreSQL primary key when the
    # table is configured that way.  Existing IDs are preserved.
    # Only NULL/duplicate IDs receive new generated values.
    # ============================================================

    cur.execute("""
        CREATE SEQUENCE IF NOT EXISTS
        subject_semester_map_id_seq
    """)

    cur.execute("""
        SELECT data_type
        FROM information_schema.columns
        WHERE table_schema = 'public'
          AND table_name = 'subject_semester_map'
          AND column_name = 'id'
    """)

    id_type_row = cur.fetchone()

    if not id_type_row:
        raise RuntimeError(
            "subject_semester_map.id column could not be verified."
        )

    id_data_type = str(id_type_row[0]).lower()

    if id_data_type not in (
        "smallint",
        "integer",
        "bigint",
    ):
        raise RuntimeError(
            "subject_semester_map.id must be an integer column; "
            f"found {id_data_type!r}."
        )

    cur.execute("""
        SELECT COALESCE(MAX(id), 0)
        FROM subject_semester_map
    """)

    max_id_row = cur.fetchone()
    max_id = (
        int(max_id_row[0])
        if max_id_row and max_id_row[0] is not None
        else 0
    )

    cur.execute("""
        SELECT setval(
            'subject_semester_map_id_seq',
            %s,
            false
        )
    """, (max_id + 1,))

    # Repair NULL IDs.
    cur.execute("""
        UPDATE subject_semester_map
        SET id = nextval('subject_semester_map_id_seq')
        WHERE id IS NULL
    """)

    repaired_null_ids = cur.rowcount

    # Reposition the sequence after NULL-ID repair.
    cur.execute("""
        SELECT COALESCE(MAX(id), 0)
        FROM subject_semester_map
    """)

    max_id = int(cur.fetchone()[0] or 0)

    cur.execute("""
        SELECT setval(
            'subject_semester_map_id_seq',
            %s,
            false
        )
    """, (max_id + 1,))

    # Repair duplicate IDs without deleting mapping data.
    cur.execute("""
        WITH duplicate_rows AS (
            SELECT
                ctid,
                id,
                ROW_NUMBER() OVER (
                    PARTITION BY id
                    ORDER BY ctid
                ) AS rn
            FROM subject_semester_map
            WHERE id IS NOT NULL
        ),
        rows_to_repair AS (
            SELECT ctid
            FROM duplicate_rows
            WHERE rn > 1
        )
        UPDATE subject_semester_map AS s
        SET id = nextval('subject_semester_map_id_seq')
        FROM rows_to_repair AS r
        WHERE s.ctid = r.ctid
    """)

    repaired_duplicate_ids = cur.rowcount

    print(
        "🔧 subject_semester_map NULL IDs repaired:",
        repaired_null_ids
    )
    print(
        "🔧 subject_semester_map duplicate IDs repaired:",
        repaired_duplicate_ids
    )

    # Final sequence position.
    cur.execute("""
        SELECT COALESCE(MAX(id), 0)
        FROM subject_semester_map
    """)

    max_id = int(cur.fetchone()[0] or 0)

    cur.execute("""
        SELECT setval(
            'subject_semester_map_id_seq',
            %s,
            false
        )
    """, (max_id + 1,))

    cur.execute("""
        ALTER TABLE subject_semester_map
        ALTER COLUMN id
        SET DEFAULT nextval('subject_semester_map_id_seq')
    """)

    cur.execute("""
        ALTER SEQUENCE subject_semester_map_id_seq
        OWNED BY subject_semester_map.id
    """)

    # ============================================================
    # 10. ENSURE A PRIMARY KEY EXISTS
    #
    # Prefer id when the existing table does not already have a
    # valid logical 4-column primary key.
    # ============================================================

    cur.execute("""
        SELECT
            con.conname,
            ARRAY(
                SELECT a.attname
                FROM unnest(con.conkey) WITH ORDINALITY AS k(attnum, ord)
                JOIN pg_attribute a
                  ON a.attrelid = con.conrelid
                 AND a.attnum = k.attnum
                ORDER BY k.ord
            ) AS columns
        FROM pg_constraint con
        JOIN pg_class rel
          ON rel.oid = con.conrelid
        JOIN pg_namespace nsp
          ON nsp.oid = rel.relnamespace
        WHERE nsp.nspname = 'public'
          AND rel.relname = 'subject_semester_map'
          AND con.contype = 'p'
    """)

    primary_key_rows = cur.fetchall()

    if not primary_key_rows:
        cur.execute("""
            ALTER TABLE subject_semester_map
            ALTER COLUMN id SET NOT NULL
        """)

        cur.execute("""
            ALTER TABLE subject_semester_map
            ADD CONSTRAINT subject_semester_map_pkey
            PRIMARY KEY (id)
        """)

        print("🔑 Created subject_semester_map PRIMARY KEY (id).")

    else:
        pk_name, pk_columns = primary_key_rows[0]
        pk_columns = [
            str(c).strip()
            for c in (pk_columns or [])
        ]

        if pk_columns != ["id"]:
            # A 4-column logical primary key is valid for sync, so
            # preserve it.  An obsolete/other primary key is replaced
            # with the stable surrogate id.
            logical_columns = [
                "subject_id",
                "semester",
                "department",
                "section",
            ]

            if pk_columns != logical_columns:
                print(
                    "🔧 Replacing non-standard "
                    "subject_semester_map PRIMARY KEY:",
                    pk_name,
                    pk_columns
                )

                cur.execute(
                    f"""
                        ALTER TABLE subject_semester_map
                        DROP CONSTRAINT IF EXISTS "{pk_name}"
                    """
                )

                cur.execute("""
                    ALTER TABLE subject_semester_map
                    ALTER COLUMN id SET NOT NULL
                """)

                cur.execute("""
                    ALTER TABLE subject_semester_map
                    ADD CONSTRAINT subject_semester_map_pkey
                    PRIMARY KEY (id)
                """)

    # ============================================================
    # 11. ENSURE THE CORRECT LOGICAL UNIQUE INDEX
    #
    # This is separate from the surrogate primary key.
    # ============================================================

    cur.execute("""
        CREATE UNIQUE INDEX IF NOT EXISTS
        uq_subject_semester_map_logical
        ON subject_semester_map (
            subject_id,
            semester,
            department,
            section
        )
    """)

    cur.execute("""
        CREATE INDEX IF NOT EXISTS
        idx_subject_semester_map_last_updated
        ON subject_semester_map(last_updated)
    """)

    cur.execute("""
        CREATE INDEX IF NOT EXISTS
        idx_subject_semester_map_lookup
        ON subject_semester_map(
            subject_id,
            semester,
            department,
            section
        )
    """)

    print(
        "✅ Mapping identity:"
        " subject_id + semester + department + section"
    )

    # ============================================================
    # 12. DYNAMICALLY REBUILD FROM SUBJECT MASTER
    #
    # No application values are hard-coded.
    # ============================================================

    cur.execute("""
        SELECT EXISTS (
            SELECT 1
            FROM information_schema.tables
            WHERE table_schema = 'public'
              AND table_name = 'subjects'
        )
    """)

    if cur.fetchone()[0]:
        cur.execute("""
            INSERT INTO subject_semester_map (
                subject_id,
                semester,
                department,
                section,
                last_updated,
                version,
                sync_pending
            )
            SELECT DISTINCT
                TRIM(s.subject_id),
                TRIM(s.semester),
                TRIM(s.department),
                'ALL',
                CURRENT_TIMESTAMP,
                1,
                0
            FROM subjects s
            WHERE s.subject_id IS NOT NULL
              AND TRIM(s.subject_id) <> ''
              AND s.semester IS NOT NULL
              AND TRIM(s.semester) <> ''
              AND s.department IS NOT NULL
              AND TRIM(s.department) <> ''
            ON CONFLICT (
                subject_id,
                semester,
                department,
                section
            )
            DO NOTHING
        """)

        print(
            "📚 Subject-master mappings synchronized dynamically."
        )

    # ============================================================
    # 13. DYNAMICALLY REBUILD FROM FACULTY SUBJECT MAP
    # ============================================================

    cur.execute("""
        SELECT EXISTS (
            SELECT 1
            FROM information_schema.tables
            WHERE table_schema = 'public'
              AND table_name = 'faculty_subject_map'
        )
    """)

    if cur.fetchone()[0]:
        cur.execute("""
            SELECT column_name
            FROM information_schema.columns
            WHERE table_schema = 'public'
              AND table_name = 'faculty_subject_map'
        """)

        faculty_columns = {
            row[0]
            for row in cur.fetchall()
        }

        required = {
            "subject_id",
            "semester",
            "department",
            "section",
        }

        if required.issubset(faculty_columns):
            cur.execute("""
                INSERT INTO subject_semester_map (
                    subject_id,
                    semester,
                    department,
                    section,
                    last_updated,
                    version,
                    sync_pending
                )
                SELECT DISTINCT
                    TRIM(f.subject_id),
                    TRIM(f.semester),
                    TRIM(f.department),
                    COALESCE(
                        NULLIF(TRIM(f.section), ''),
                        'ALL'
                    ),
                    CURRENT_TIMESTAMP,
                    1,
                    0
                FROM faculty_subject_map f
                WHERE f.subject_id IS NOT NULL
                  AND TRIM(f.subject_id) <> ''
                  AND f.semester IS NOT NULL
                  AND TRIM(f.semester) <> ''
                  AND f.department IS NOT NULL
                  AND TRIM(f.department) <> ''
                ON CONFLICT (
                    subject_id,
                    semester,
                    department,
                    section
                )
                DO NOTHING
            """)

            print(
                "📚 Faculty mappings synchronized dynamically."
            )

    # ============================================================
    # 14. FINAL VERIFICATION
    # ============================================================

    cur.execute("""
        SELECT COUNT(*)
        FROM subject_semester_map
        WHERE subject_id IS NOT NULL
          AND TRIM(subject_id) <> ''
          AND semester IS NOT NULL
          AND TRIM(semester) <> ''
          AND department IS NOT NULL
          AND TRIM(department) <> ''
          AND section IS NOT NULL
          AND TRIM(section) <> ''
    """)

    valid_mapping_count = cur.fetchone()[0]

    cur.execute("""
        SELECT COUNT(*)
        FROM subject_semester_map
    """)

    total_mapping_count = cur.fetchone()[0]

    cur.execute("""
        SELECT COUNT(*)
        FROM subject_semester_map
        WHERE id IS NULL
    """)

    null_id_count = cur.fetchone()[0]

    if null_id_count:
        raise RuntimeError(
            "subject_semester_map still contains "
            f"{null_id_count} NULL id value(s)."
        )

    print("📊 Total mapping rows:", total_mapping_count)
    print("📊 Valid mapping rows:", valid_mapping_count)
    print("✅ subject_semester_map is ready.")
    print("=" * 80)


def ensure_subjects_for_timetable_records(cur, records):
    """
    Ensures every subject referenced by incoming timetable records
    already exists in the Cloud subject master BEFORE timetable rows
    are inserted.

    This is fully dynamic:
      * subject IDs come from the incoming records;
      * name/type/department/semester come from the incoming data;
      * no subject or department is hard-coded.

    This prevents a timetable foreign-key failure when a fresh or
    restored Cloud database receives timetable data before the
    corresponding subject-master row.
    """

    if not records:
        return 0

    cur.execute("""
        SELECT EXISTS (
            SELECT 1
            FROM information_schema.tables
            WHERE table_schema = 'public'
              AND table_name = 'subjects'
        )
    """)

    if not cur.fetchone()[0]:
        raise RuntimeError(
            "Cloud subjects table does not exist."
        )

    inserted = 0
    seen = set()

    for record in records:
        if not isinstance(record, dict):
            continue

        subject_id = str(
            record.get("subject_id")
            or record.get("subject")
            or ""
        ).strip()

        if not subject_id:
            continue

        subject_key = subject_id.upper()

        if subject_key in seen:
            continue

        seen.add(subject_key)

        subject_name = str(
            record.get("subject_name")
            or subject_id
        ).strip()

        department = str(
            record.get("department")
            or ""
        ).strip()

        semester = str(
            record.get("semester")
            or ""
        ).strip()

        subject_type = str(
            record.get("type")
            or ""
        ).strip()

        # First check whether the subject already exists.
        cur.execute("""
            SELECT 1
            FROM subjects
            WHERE LOWER(TRIM(subject_id))
                  = LOWER(TRIM(%s))
            LIMIT 1
        """, (subject_id,))

        if cur.fetchone():
            continue

        if not department or not semester:
            print(
                "⚠ Cannot create missing subject-master row "
                "without department/semester:",
                subject_id
            )
            continue

        cur.execute("""
            INSERT INTO subjects (
                subject_id,
                subject_name,
                department,
                semester,
                type
            )
            VALUES (%s, %s, %s, %s, %s)
            ON CONFLICT DO NOTHING
        """, (
            subject_id,
            subject_name,
            department,
            semester,
            subject_type or None,
        ))

        inserted += cur.rowcount

    if inserted:
        print(
            "📚 Missing timetable subject-master rows created:",
            inserted
        )


    # Also create the corresponding subject-semester-department
    # mapping from the same timetable payload.  This keeps the
    # mapping available immediately, including after a fresh restore.
    cur.execute("""
        SELECT EXISTS (
            SELECT 1
            FROM information_schema.tables
            WHERE table_schema = 'public'
              AND table_name = 'subject_semester_map'
        )
    """)

    if cur.fetchone()[0]:
        mapping_rows = []

        for record in records:
            if not isinstance(record, dict):
                continue

            subject_id = str(
                record.get("subject_id")
                or record.get("subject")
                or ""
            ).strip()

            semester = str(
                record.get("semester")
                or ""
            ).strip()

            department = str(
                record.get("department")
                or ""
            ).strip()

            section = str(
                record.get("section")
                or "ALL"
            ).strip()

            if not section:
                section = "ALL"

            if subject_id and semester and department:
                mapping_rows.append({
                    "subject_id": subject_id,
                    "semester": semester,
                    "department": department,
                    "section": section,
                })

        if mapping_rows:
            cur.executemany("""
                INSERT INTO subject_semester_map (
                    subject_id,
                    semester,
                    department,
                    section,
                    last_updated,
                    version,
                    sync_pending
                )
                VALUES (
                    %(subject_id)s,
                    %(semester)s,
                    %(department)s,
                    %(section)s,
                    CURRENT_TIMESTAMP,
                    1,
                    0
                )
                ON CONFLICT (
                    subject_id,
                    semester,
                    department,
                    section
                )
                DO NOTHING
            """, mapping_rows)

            print(
                "📚 Timetable subject mappings ensured:",
                cur.rowcount
            )

    return inserted
# ======================================================
# STARTUP – CREATE TABLES (FINAL PRODUCTION SAFE VERSION)
# ======================================================

@app.on_event("startup")
def startup():

    print("🚀 APP STARTING...")

    try:
        import os
        db_url = os.getenv("DATABASE_URL", "")
        print("🌍 DATABASE_URL:", db_url.split("@")[-1])

        # 🔥 STEP 1: Initialize DB pool
        init_db_pool()
        print("✅ DB Pool initialized")

        # 🔥 STEP 2: Test DB connection
        conn = connect_db()
        cur = conn.cursor()

        cur.execute("SELECT 1")
        print("✅ DB TEST SUCCESS")


        # ======================================================
        # USERS
        # ======================================================
        cur.execute("""
            CREATE TABLE IF NOT EXISTS users(
                username TEXT PRIMARY KEY,
                password TEXT NOT NULL,
                role TEXT NOT NULL,
                active INTEGER DEFAULT 1
            )
        """)

        # ======================================================
        # STUDENTS (SYNC SAFE + SESSION YEAR FIX)
        # ======================================================
        cur.execute("""
            CREATE TABLE IF NOT EXISTS students(
                sbrn TEXT PRIMARY KEY,
                sync_id UUID,
                name TEXT,
                department TEXT,
                semester TEXT,
                section TEXT,
                session_year TEXT,

                mobile_no TEXT,
                father_name TEXT,
                district TEXT,
                photo TEXT,

                dob TEXT,
                address TEXT,
                state TEXT,
                pincode TEXT,
                gender TEXT,
                sr_no TEXT,

                course TEXT,
                batch TEXT,
                admission_date TEXT,
                year_semester TEXT,

                academic_status TEXT DEFAULT 'REGULAR',

                last_updated TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
                version INTEGER DEFAULT 1,
                sync_pending INTEGER DEFAULT 0,
                is_deleted INTEGER DEFAULT 0,
                deleted_at TIMESTAMP
            )
        """)

        # ======================================================
        # SAFE COLUMN REPAIR
        # ======================================================

        cur.execute("ALTER TABLE students ADD COLUMN IF NOT EXISTS sync_id UUID")
        cur.execute("ALTER TABLE students ADD COLUMN IF NOT EXISTS session_year TEXT")
        cur.execute("ALTER TABLE students ADD COLUMN IF NOT EXISTS mobile_no TEXT")
        cur.execute("ALTER TABLE students ADD COLUMN IF NOT EXISTS father_name TEXT")
        cur.execute("ALTER TABLE students ADD COLUMN IF NOT EXISTS district TEXT")
        cur.execute("ALTER TABLE students ADD COLUMN IF NOT EXISTS photo TEXT")

        cur.execute("ALTER TABLE students ADD COLUMN IF NOT EXISTS dob TEXT")
        cur.execute("ALTER TABLE students ADD COLUMN IF NOT EXISTS address TEXT")
        cur.execute("ALTER TABLE students ADD COLUMN IF NOT EXISTS state TEXT")
        cur.execute("ALTER TABLE students ADD COLUMN IF NOT EXISTS pincode TEXT")
        cur.execute("ALTER TABLE students ADD COLUMN IF NOT EXISTS gender TEXT")
        cur.execute("ALTER TABLE students ADD COLUMN IF NOT EXISTS sr_no TEXT")

        cur.execute("ALTER TABLE students ADD COLUMN IF NOT EXISTS course TEXT")
        cur.execute("ALTER TABLE students ADD COLUMN IF NOT EXISTS batch TEXT")
        cur.execute("ALTER TABLE students ADD COLUMN IF NOT EXISTS admission_date TEXT")
        cur.execute("ALTER TABLE students ADD COLUMN IF NOT EXISTS year_semester TEXT")
        cur.execute("ALTER TABLE students ADD COLUMN IF NOT EXISTS academic_status TEXT DEFAULT 'REGULAR'")

        # 🛠 WORKSHOP GROUP
        cur.execute("""
            ALTER TABLE students
            ADD COLUMN IF NOT EXISTS student_group TEXT
        """)

        cur.execute("ALTER TABLE students ADD COLUMN IF NOT EXISTS last_updated TIMESTAMP DEFAULT CURRENT_TIMESTAMP")
        cur.execute("ALTER TABLE students ADD COLUMN IF NOT EXISTS version INTEGER DEFAULT 1")
        cur.execute("ALTER TABLE students ADD COLUMN IF NOT EXISTS sync_pending INTEGER DEFAULT 0")
        cur.execute("ALTER TABLE students ADD COLUMN IF NOT EXISTS is_deleted INTEGER DEFAULT 0")
        cur.execute("ALTER TABLE students ADD COLUMN IF NOT EXISTS deleted_at TIMESTAMP")

        # 🔒 MANUAL DETENTION LOCK COLUMN (FINAL FIX)
        cur.execute("""
            ALTER TABLE students
            ADD COLUMN IF NOT EXISTS status_locked INTEGER DEFAULT 0
        """)

        # ======================================================
        # FACULTY TABLE (NEW)
        # ======================================================

        cur.execute("""
            CREATE TABLE IF NOT EXISTS faculty(
                faculty_id TEXT PRIMARY KEY,
                name TEXT,
                department TEXT,
                mobile TEXT,
                email TEXT,
                designation TEXT,
                last_updated TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
                version INTEGER DEFAULT 1,
                is_deleted INTEGER DEFAULT 0
            )
        """)

        # ======================================================
        # SUBJECTS
        # ======================================================

        cur.execute("""
            CREATE TABLE IF NOT EXISTS subjects(
                subject_id TEXT,
                subject_name TEXT NOT NULL,
                department TEXT,
                semester TEXT,
                type TEXT,
                PRIMARY KEY (subject_id, semester, department)
            )
        """)

        # ======================================================
        # SUBJECT → SEMESTER → DEPARTMENT MAP
        # PERMANENT CLOUD AUTHORITATIVE SOURCE
        # ======================================================

        # ======================================================
        # ROOMS
        # ======================================================

        cur.execute("""
        CREATE TABLE IF NOT EXISTS rooms(
            room_id TEXT PRIMARY KEY,
            room_name TEXT,
            capacity INTEGER,
            last_updated TIMESTAMP DEFAULT CURRENT_TIMESTAMP
        )
        """)

        # ======================================================
        # DEPARTMENTS
        # ======================================================

        cur.execute("""
        CREATE TABLE IF NOT EXISTS departments(
            id SERIAL PRIMARY KEY,
            name TEXT UNIQUE,
            last_updated TIMESTAMP DEFAULT CURRENT_TIMESTAMP
        )
        """)

        # ======================================================
        # FACULTY SUBJECT MAP
        # CLOUD AUTHORITATIVE SCHEMA
        # ======================================================

        cur.execute("""
        CREATE TABLE IF NOT EXISTS faculty_subject_map(
            faculty_id TEXT,
            subject_id TEXT,
            department TEXT,
            semester TEXT,
            section TEXT DEFAULT 'ALL',

            subject_type TEXT,
            assignment TEXT,
            status TEXT DEFAULT 'ACTIVE',

            last_updated TIMESTAMP DEFAULT CURRENT_TIMESTAMP,

            PRIMARY KEY (
                faculty_id,
                subject_id,
                semester,
                department,
                section
            )
        )
        """)

        # ======================================================
        # FACULTY SUBJECT MAP - SAFE COLUMN MIGRATION
        # ======================================================

        cur.execute("""
        ALTER TABLE faculty_subject_map
        ADD COLUMN IF NOT EXISTS subject_type TEXT
        """)

        cur.execute("""
        ALTER TABLE faculty_subject_map
        ADD COLUMN IF NOT EXISTS assignment TEXT
        """)

        cur.execute("""
        ALTER TABLE faculty_subject_map
        ADD COLUMN IF NOT EXISTS status TEXT DEFAULT 'ACTIVE'
        """)

        cur.execute("""
        ALTER TABLE faculty_subject_map
        ADD COLUMN IF NOT EXISTS last_updated
        TIMESTAMP DEFAULT CURRENT_TIMESTAMP
        """)

        # ======================================================
        # FACULTY SUBJECT MAP - POSTGRESQL ID REPAIR
        # ======================================================
        #
        # IMPORTANT:
        #
        # PostgreSQL "id" is ONLY a cloud-side surrogate ID.
        #
        # It is NOT the Local ↔ Cloud synchronization identity.
        #
        # FSM logical identity remains:
        #
        #     faculty_id
        #     subject_id
        #     semester
        #     department
        #     section
        #
        # Local SQLite IDs must NEVER be copied into this ID.
        #
        # This migration safely repairs:
        #
        #     1. Missing id column
        #     2. NULL IDs
        #     3. Duplicate IDs
        #     4. Sequence position
        #     5. Future automatic IDs
        #
        # ======================================================

        print(
            "🔧 Checking faculty_subject_map PostgreSQL ID..."
        )

        # ------------------------------------------------------
        # 1. CREATE SEQUENCE
        # ------------------------------------------------------

        cur.execute("""
            CREATE SEQUENCE IF NOT EXISTS
            faculty_subject_map_id_seq
        """)

        # ------------------------------------------------------
        # 2. ADD ID COLUMN IF NECESSARY
        # ------------------------------------------------------

        cur.execute("""
            ALTER TABLE faculty_subject_map
            ADD COLUMN IF NOT EXISTS id BIGINT
        """)

        # ------------------------------------------------------
        # 3. REMOVE UNIQUE INDEX TEMPORARILY
        #
        # This is important because an older deployment may
        # already have a partially-created/old index.
        # ------------------------------------------------------

        cur.execute("""
            DROP INDEX IF EXISTS
            idx_faculty_subject_map_id_unique
        """)

        # ------------------------------------------------------
        # 4. FIND CURRENT MAXIMUM ID
        # ------------------------------------------------------

        cur.execute("""
            SELECT COALESCE(MAX(id), 0)
            FROM faculty_subject_map
        """)

        max_id_row = cur.fetchone()

        max_id = (
            int(max_id_row[0])
            if max_id_row
            and max_id_row[0] is not None
            else 0
        )

        print(
            f"🔢 Current faculty_subject_map MAX(id): {max_id}"
        )

        # ------------------------------------------------------
        # 5. POSITION SEQUENCE
        #
        # If MAX(id) = 24004
        #
        # next generated ID will be:
        #
        #     24005
        #
        # ------------------------------------------------------

        cur.execute("""
            SELECT setval(
                'faculty_subject_map_id_seq',
                %s,
                false
            )
        """, (
            max_id + 1,
        ))

        # ------------------------------------------------------
        # 6. REPAIR NULL IDs
        # ------------------------------------------------------

        cur.execute("""
            UPDATE faculty_subject_map
            SET id = nextval(
                'faculty_subject_map_id_seq'
            )
            WHERE id IS NULL
        """)

        repaired_null_ids = cur.rowcount

        print(
            "🔧 Repaired NULL faculty_subject_map IDs:",
            repaired_null_ids
        )

        # ------------------------------------------------------
        # 7. REPAIR DUPLICATE IDs
        #
        # Example:
        #
        #     id = 81
        #     id = 81
        #     id = 81
        #
        # Keep the first row as 81.
        #
        # The other rows receive:
        #
        #     24005
        #     24006
        #
        # We use PostgreSQL ctid ONLY for this migration to
        # uniquely identify the duplicate physical rows.
        # ------------------------------------------------------

        cur.execute("""
            WITH duplicate_rows AS (
                SELECT
                    ctid,
                    id,
                    ROW_NUMBER() OVER (
                        PARTITION BY id
                        ORDER BY ctid
                    ) AS rn
                FROM faculty_subject_map
                WHERE id IS NOT NULL
            ),
            rows_to_repair AS (
                SELECT ctid
                FROM duplicate_rows
                WHERE rn > 1
            )
            UPDATE faculty_subject_map AS f
            SET id = nextval(
                'faculty_subject_map_id_seq'
            )
            FROM rows_to_repair AS r
            WHERE f.ctid = r.ctid
        """)

        repaired_duplicate_ids = cur.rowcount

        print(
            "🔧 Repaired duplicate faculty_subject_map IDs:",
            repaired_duplicate_ids
        )

        # ------------------------------------------------------
        # 8. RE-CHECK MAXIMUM ID
        #
        # Duplicate/NULL repair may have generated new IDs.
        # Synchronize the sequence again so the next INSERT
        # can never collide.
        # ------------------------------------------------------

        cur.execute("""
            SELECT COALESCE(MAX(id), 0)
            FROM faculty_subject_map
        """)

        max_id_row = cur.fetchone()

        max_id = (
            int(max_id_row[0])
            if max_id_row
            and max_id_row[0] is not None
            else 0
        )

        print(
            f"🔢 Final faculty_subject_map MAX(id): {max_id}"
        )

        # ------------------------------------------------------
        # 9. SET SEQUENCE TO FINAL MAX + 1
        # ------------------------------------------------------

        cur.execute("""
            SELECT setval(
                'faculty_subject_map_id_seq',
                %s,
                false
            )
        """, (
            max_id + 1,
        ))

        # ------------------------------------------------------
        # 10. VERIFY NO NULL IDs REMAIN
        # ------------------------------------------------------

        cur.execute("""
            SELECT COUNT(*)
            FROM faculty_subject_map
            WHERE id IS NULL
        """)

        null_id_count = cur.fetchone()[0]

        if null_id_count != 0:

            raise RuntimeError(
                "faculty_subject_map still contains "
                f"{null_id_count} NULL ID(s)."
            )

        print(
            "✅ No NULL faculty_subject_map IDs remain."
        )

        # ------------------------------------------------------
        # 11. VERIFY NO DUPLICATE IDs REMAIN
        # ------------------------------------------------------

        cur.execute("""
            SELECT id, COUNT(*)
            FROM faculty_subject_map
            GROUP BY id
            HAVING COUNT(*) > 1
            LIMIT 1
        """)

        duplicate_id_row = cur.fetchone()

        if duplicate_id_row:

            raise RuntimeError(
                "faculty_subject_map still contains "
                f"duplicate ID={duplicate_id_row[0]}."
            )

        print(
            "✅ No duplicate faculty_subject_map IDs remain."
        )

        # ------------------------------------------------------
        # 12. ID MUST NEVER BE NULL AGAIN
        # ------------------------------------------------------

        cur.execute("""
            ALTER TABLE faculty_subject_map
            ALTER COLUMN id
            SET NOT NULL
        """)

        # ------------------------------------------------------
        # 13. FUTURE INSERTS AUTOMATICALLY GENERATE ID
        # ------------------------------------------------------

        cur.execute("""
            ALTER TABLE faculty_subject_map
            ALTER COLUMN id
            SET DEFAULT nextval(
                'faculty_subject_map_id_seq'
            )
        """)

        # ------------------------------------------------------
        # 14. CREATE UNIQUE INDEX
        # ------------------------------------------------------

        cur.execute("""
            CREATE UNIQUE INDEX
            idx_faculty_subject_map_id_unique
            ON faculty_subject_map(id)
        """)

        # ------------------------------------------------------
        # 15. OWN SEQUENCE BY ID COLUMN
        # ------------------------------------------------------

        cur.execute("""
            ALTER SEQUENCE faculty_subject_map_id_seq
            OWNED BY faculty_subject_map.id
        """)

        # ------------------------------------------------------
        # 16. FINAL VERIFICATION
        # ------------------------------------------------------

        cur.execute("""
            SELECT
                COUNT(*) AS total_rows,
                COUNT(id) AS rows_with_id,
                COUNT(DISTINCT id) AS distinct_ids
            FROM faculty_subject_map
        """)

        fsm_id_stats = cur.fetchone()

        print(
            "📊 faculty_subject_map ID verification:"
        )

        print(
            f"   Total rows      : {fsm_id_stats[0]}"
        )

        print(
            f"   Rows with ID    : {fsm_id_stats[1]}"
        )

        print(
            f"   Distinct IDs    : {fsm_id_stats[2]}"
        )

        if (
            fsm_id_stats[0] !=
            fsm_id_stats[1]
        ):

            raise RuntimeError(
                "faculty_subject_map ID verification failed: "
                "some rows still have NULL IDs."
            )

        if (
            fsm_id_stats[0] !=
            fsm_id_stats[2]
        ):

            raise RuntimeError(
                "faculty_subject_map ID verification failed: "
                "duplicate IDs still exist."
            )

        print(
            "✅ faculty_subject_map PostgreSQL ID is ready"
        )

        # ======================================================
        # SUBJECT → SEMESTER → DEPARTMENT MAP
        # RUN AFTER FACULTY SUBJECT MAP EXISTS
        # ======================================================

        ensure_subject_semester_map(conn, cur)

        # ======================================================
        # TIMETABLE
        # ======================================================

        cur.execute("""
            CREATE TABLE IF NOT EXISTS timetable_slots(
                id SERIAL PRIMARY KEY,
                department TEXT NOT NULL,
                semester TEXT NOT NULL,
                section TEXT NOT NULL,
                day TEXT NOT NULL,
                period_no INTEGER NOT NULL,
                period_len INTEGER,
                type TEXT,
                subject_id TEXT,
                faculty_id TEXT,
                room TEXT,
                last_updated TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
                version INTEGER DEFAULT 1,
                sync_pending INTEGER DEFAULT 0
            )
        """)

        # ======================================================
        # SEMESTER DATES
        # ======================================================

        cur.execute("""
            CREATE TABLE IF NOT EXISTS semester_dates(
                department TEXT,
                semester TEXT,
                start_date DATE,
                end_date DATE,
                PRIMARY KEY (department, semester)
            )
        """)

        # ======================================================
        # HOLIDAYS
        # ======================================================

        cur.execute("""
            CREATE TABLE IF NOT EXISTS holidays(
                date DATE PRIMARY KEY,
                description TEXT
            )
        """)

        # ======================================================
        # ATTENDANCE DAILY
        # ======================================================

        cur.execute("""
            CREATE TABLE IF NOT EXISTS attendance_daily(
                sbrn TEXT NOT NULL,
                subject_id TEXT NOT NULL,
                subject TEXT NOT NULL,
                semester TEXT NOT NULL,
                section TEXT NOT NULL,
                class_date DATE NOT NULL,
                attended INTEGER NOT NULL,
                periods INTEGER NOT NULL DEFAULT 0,
                last_updated TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
                PRIMARY KEY (
                    sbrn,
                    subject_id,
                    semester,
                    section,
                    class_date
                )
            );
        """)

        # ------------------------------------------------------
        # SAFE MIGRATION FOR EXISTING CLOUD DATABASE
        # ------------------------------------------------------

        cur.execute("""
            ALTER TABLE attendance_daily
            ADD COLUMN IF NOT EXISTS periods INTEGER DEFAULT 0
        """)

        cur.execute("""
            UPDATE attendance_daily
            SET periods = 0
            WHERE periods IS NULL
        """)

        # ======================================================
        # ACTIVITY ATTENDANCE
        # LOCAL ↔ CLOUD SYNC READY
        # ======================================================

        cur.execute("""
            CREATE TABLE IF NOT EXISTS activity_attendance(
                id SERIAL PRIMARY KEY,

                sbrn TEXT NOT NULL,

                activity_type TEXT,
                activity_name TEXT,

                date DATE,

                weightage DOUBLE PRECISION DEFAULT 1,

                weight_theory DOUBLE PRECISION DEFAULT 0,
                weight_practical DOUBLE PRECISION DEFAULT 0,

                semester TEXT,
                section TEXT,

                session_year TEXT,
                department TEXT,

                last_updated TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
                version INTEGER DEFAULT 1,
                sync_pending INTEGER DEFAULT 0
            )
        """)

        # ======================================================
        # SAFE COLUMN MIGRATION
        # ======================================================

        cur.execute("""
            ALTER TABLE activity_attendance
            ADD COLUMN IF NOT EXISTS weight_theory
            DOUBLE PRECISION DEFAULT 0
        """)

        cur.execute("""
            ALTER TABLE activity_attendance
            ADD COLUMN IF NOT EXISTS weight_practical
            DOUBLE PRECISION DEFAULT 0
        """)

        cur.execute("""
            ALTER TABLE activity_attendance
            ADD COLUMN IF NOT EXISTS session_year
            TEXT
        """)

        cur.execute("""
            ALTER TABLE activity_attendance
            ADD COLUMN IF NOT EXISTS department
            TEXT
        """)

        cur.execute("""
            ALTER TABLE activity_attendance
            ADD COLUMN IF NOT EXISTS last_updated
            TIMESTAMP DEFAULT CURRENT_TIMESTAMP
        """)

        cur.execute("""
            ALTER TABLE activity_attendance
            ADD COLUMN IF NOT EXISTS version
            INTEGER DEFAULT 1
        """)

        cur.execute("""
            ALTER TABLE activity_attendance
            ADD COLUMN IF NOT EXISTS sync_pending
            INTEGER DEFAULT 0
        """)

        # ======================================================
        # SAFE DEFAULT REPAIR
        # ======================================================

        cur.execute("""
            UPDATE activity_attendance
            SET version = 1
            WHERE version IS NULL
        """)

        cur.execute("""
            UPDATE activity_attendance
            SET sync_pending = 0
            WHERE sync_pending IS NULL
        """)

        cur.execute("""
            UPDATE activity_attendance
            SET last_updated = CURRENT_TIMESTAMP
            WHERE last_updated IS NULL
        """)

        # ======================================================
        # PERFORMANCE INDEX
        # ======================================================

        cur.execute("""
            CREATE INDEX IF NOT EXISTS
            idx_activity_lookup
            ON activity_attendance (
                sbrn,
                semester,
                date
            )
        """)

        # ======================================================
        # ACTIVITY DATE INDEX
        # ======================================================

        cur.execute("""
            CREATE INDEX IF NOT EXISTS
            idx_activity_date
            ON activity_attendance (
                activity_type,
                semester,
                session_year,
                date
            )
        """)

        # ======================================================
        # SYNC INDEX
        # ======================================================

        cur.execute("""
            CREATE INDEX IF NOT EXISTS
            idx_activity_sync
            ON activity_attendance (
                sync_pending,
                last_updated
            )
        """)

        # ======================================================
        # CHECK FOR DUPLICATES
        # ======================================================
        #
        # IMPORTANT:
        # Do not automatically delete duplicate production data.
        # If duplicates exist, stop before creating the unique index.
        # ======================================================

        cur.execute("""
            SELECT
                sbrn,
                activity_type,
                semester,
                session_year,
                date,
                COUNT(*) AS duplicate_count
            FROM activity_attendance
            GROUP BY
                sbrn,
                activity_type,
                semester,
                session_year,
                date
            HAVING COUNT(*) > 1
            LIMIT 1
        """)

        duplicate_row = cur.fetchone()

        if duplicate_row:

            raise RuntimeError(
                "❌ Duplicate activity_attendance records detected. "
                "The logical unique index was not created. "
                "Please review the duplicate records before continuing."
            )

        # ======================================================
        # LOGICAL UNIQUE KEY
        # ======================================================
        #
        # Activity identity:
        #
        #   sbrn
        #   activity_type
        #   semester
        #   session_year
        #   date
        #
        # This logical identity is used for Local ↔ Cloud sync.
        # SQLite/PostgreSQL auto-increment IDs are NOT used
        # as the cross-database identity.
        #
        # ======================================================

        cur.execute("""
            CREATE UNIQUE INDEX IF NOT EXISTS
            uq_activity_attendance_sync_key
            ON activity_attendance (
                sbrn,
                activity_type,
                semester,
                session_year,
                date
            )
        """)

        # ======================================================
        # VERIFY ACTIVITY ATTENDANCE SCHEMA
        # ======================================================

        cur.execute("""
            SELECT
                column_name
            FROM information_schema.columns
            WHERE table_schema = 'public'
            AND table_name = 'activity_attendance'
            ORDER BY ordinal_position
        """)

        activity_columns = [
            row[0]
            for row in cur.fetchall()
        ]

        required_activity_columns = [
            "id",
            "sbrn",
            "activity_type",
            "activity_name",
            "date",
            "weightage",
            "weight_theory",
            "weight_practical",
            "semester",
            "section",
            "session_year",
            "department",
            "last_updated",
            "version",
            "sync_pending",
        ]

        missing_activity_columns = [
            column
            for column in required_activity_columns
            if column not in activity_columns
        ]

        if missing_activity_columns:

            raise RuntimeError(
                "❌ activity_attendance schema incomplete. "
                f"Missing columns: {missing_activity_columns}"
            )

        print(
            "✅ activity_attendance schema verified"
        )

        print(
            "   Columns:",
            ", ".join(activity_columns)
        )

        # ======================================================
        # VERIFY LOGICAL UNIQUE INDEX
        # ======================================================

        cur.execute("""
            SELECT
                indexname
            FROM pg_indexes
            WHERE schemaname = 'public'
            AND tablename = 'activity_attendance'
            AND indexname = 'uq_activity_attendance_sync_key'
        """)

        if cur.fetchone():

            print(
                "✅ activity_attendance sync unique index verified"
            )

        else:

            raise RuntimeError(
                "❌ activity_attendance sync unique index "
                "was not created."
            )


        # ======================================================
        # EXAM MARKS ID / SEQUENCE SAFETY
        #
        # Legacy imports or synchronization can leave the PostgreSQL
        # exam_marks sequence behind MAX(id). Repair it at startup.
        # ======================================================
        cur.execute("""
            SELECT EXISTS (
                SELECT 1
                FROM information_schema.tables
                WHERE table_schema = 'public'
                  AND table_name = 'exam_marks'
            )
        """)

        exam_marks_exists = cur.fetchone()[0]

        if exam_marks_exists:
            cur.execute("""
                SELECT COALESCE(MAX(id), 0)
                FROM exam_marks
            """)

            exam_marks_max_row = cur.fetchone()
            exam_marks_max_id = (
                int(exam_marks_max_row[0])
                if exam_marks_max_row and exam_marks_max_row[0] is not None
                else 0
            )

            cur.execute("""
                SELECT pg_get_serial_sequence('exam_marks', 'id')
            """)

            exam_marks_sequence_row = cur.fetchone()
            exam_marks_sequence = (
                exam_marks_sequence_row[0]
                if exam_marks_sequence_row
                else None
            )

            if exam_marks_sequence:
                if exam_marks_max_id > 0:
                    cur.execute(
                        "SELECT setval(%s, %s, true)",
                        (
                            exam_marks_sequence,
                            exam_marks_max_id,
                        ),
                    )
                else:
                    cur.execute(
                        "SELECT setval(%s, 1, false)",
                        (exam_marks_sequence,),
                    )

                print(
                    "✅ exam_marks ID sequence synchronized → "
                    f"MAX(id)={exam_marks_max_id}"
                )
            else:
                print(
                    "⚠️ exam_marks serial sequence was not found; "
                    "POST /practical-marks uses explicit ID allocation."
                )

        # ======================================================
        # PERFORMANCE INDEXES
        # ======================================================

        cur.execute("""
            CREATE INDEX IF NOT EXISTS idx_attendance_semester
            ON attendance_daily (semester);
        """)

        cur.execute("""
            CREATE INDEX IF NOT EXISTS idx_attendance_subject_id
            ON attendance_daily (subject_id);
        """)

        cur.execute("""
            CREATE INDEX IF NOT EXISTS idx_attendance_last_updated
            ON attendance_daily (last_updated);
        """)


        # ======================================================
        # COMMIT + RELEASE
        # ======================================================

        conn.commit()
        release_db(conn)

        print(
            "✅ PostgreSQL Server Ready (SYNC ENABLED)"
        )

        threading.Thread(
            target=keep_server_awake,
            daemon=True
        ).start()

            
    except Exception as e:
        import traceback
        print("❌ STARTUP FAILED:")
        traceback.print_exc()
        raise e

# ======================================================
# LOGIN
# ======================================================

# ======================================================
# LOGIN
# ======================================================

@app.post("/login")
def login(data: LoginModel):

    username = str(data.username or "").strip()

    if not username:
        raise HTTPException(
            status_code=400,
            detail="Username is required"
        )

    conn = connect_db()
    cur = conn.cursor()

    try:

        # ==================================================
        # STEP 1: FIND USER ACCOUNT
        # ==================================================

        cur.execute("""
            SELECT
                username,
                password,
                role,
                active
            FROM users
            WHERE LOWER(TRIM(username))
                  = LOWER(TRIM(%s))
            LIMIT 1
        """, (username,))

        user = cur.fetchone()

        if not user:
            raise HTTPException(
                status_code=401,
                detail="Invalid Username"
            )

        db_username = str(user[0] or "").strip()
        stored_password = user[1]
        role = user[2]
        active = user[3]

        # ==================================================
        # STEP 2: ACCOUNT STATUS
        # ==================================================

        if active == 0:
            raise HTTPException(
                status_code=403,
                detail="Account Disabled"
            )

        # ==================================================
        # STEP 3: PASSWORD
        # ==================================================

        if not verify_password(
            data.password,
            stored_password
        ):
            raise HTTPException(
                status_code=401,
                detail="Invalid Password"
            )

        # ==================================================
        # STEP 4: RESOLVE FACULTY ID
        #
        # First:
        #     faculty.username = login username
        #
        # Fallback:
        #     faculty.faculty_id = login username
        #
        # Therefore:
        #
        # CSE03 -> CSE03
        #
        # sh.1 -> faculty row whose username is sh.1
        # ==================================================

        faculty_id = None

        # --------------------------------------------------
        # TRY FACULTY USERNAME
        # --------------------------------------------------

        cur.execute("""
            SELECT faculty_id
            FROM faculty
            WHERE LOWER(TRIM(username))
                  = LOWER(TRIM(%s))
            LIMIT 1
        """, (db_username,))

        faculty_row = cur.fetchone()

        if faculty_row and faculty_row[0]:

            faculty_id = str(
                faculty_row[0]
            ).strip()

        # --------------------------------------------------
        # FALLBACK:
        # LOGIN USERNAME = FACULTY ID
        # --------------------------------------------------

        if not faculty_id:

            cur.execute("""
                SELECT faculty_id
                FROM faculty
                WHERE LOWER(TRIM(faculty_id))
                      = LOWER(TRIM(%s))
                LIMIT 1
            """, (db_username,))

            faculty_row = cur.fetchone()

            if faculty_row and faculty_row[0]:

                faculty_id = str(
                    faculty_row[0]
                ).strip()

        # ==================================================
        # DEBUG LOG
        # ==================================================

        print("\n" + "=" * 70)
        print("🔐 FACULTY LOGIN")
        print(
            f"   Login username : {db_username}"
        )
        print(
            f"   Role            : {role}"
        )
        print(
            f"   Faculty ID      : {faculty_id}"
        )
        print("=" * 70)

        # ==================================================
        # FACULTY MUST HAVE A FACULTY ID
        # ==================================================

        if str(role).lower().strip() == "faculty":

            if not faculty_id:

                raise HTTPException(
                    status_code=403,
                    detail=(
                        "Faculty account is not linked "
                        "to a faculty record. "
                        f"Username={db_username}"
                    )
                )

        # ==================================================
        # LOAD FACULTY PROFILE
        # ==================================================

        faculty_name = None
        faculty_designation = None
        faculty_department = None

        if faculty_id:
            cur.execute("""
                SELECT
                    name,
                    designation,
                    department
                FROM faculty
                WHERE LOWER(TRIM(faculty_id))
                    = LOWER(TRIM(%s))
                LIMIT 1
            """, (faculty_id,))

            profile_row = cur.fetchone()

            if profile_row:
                faculty_name = (
                    str(profile_row[0]).strip()
                    if profile_row[0] is not None
                    else None
                )

                faculty_designation = (
                    str(profile_row[1]).strip()
                    if profile_row[1] is not None
                    else None
                )

                faculty_department = (
                    str(profile_row[2]).strip()
                    if profile_row[2] is not None
                    else None
                )

        # ==================================================
        # FACULTY PROFILE DEBUG
        # ==================================================

        print(
            f"   Faculty Name    : {faculty_name}"
        )

        print(
            f"   Designation     : {faculty_designation}"
        )

        print(
            f"   Department      : {faculty_department}"
        )

        # ==================================================
        # LOGIN RESPONSE
        # ==================================================

        return {
            "status": "success",
            "username": db_username,
            "role": role,
            "faculty_id": faculty_id,

            # Actual faculty profile
            "name": faculty_name,
            "designation": faculty_designation,
            "department": faculty_department,
        }

    except HTTPException:
        raise

    except Exception as e:

        print(
            "❌ LOGIN ERROR:",
            e
        )

        raise HTTPException(
            status_code=500,
            detail=f"Login failed: {str(e)}"
        )

    finally:
        release_db(conn)


# ======================================================
# CHANGE PASSWORD
# ======================================================

@app.post("/change-password")
def change_password(data: dict = Body(...)):

    username = str(
        data.get("username") or ""
    ).strip()

    current_password = str(
        data.get("current_password") or ""
    )

    new_password = str(
        data.get("new_password") or ""
    )

    # --------------------------------------------------
    # BASIC VALIDATION
    # --------------------------------------------------

    if not username:
        raise HTTPException(
            status_code=400,
            detail="Username is required"
        )

    if not current_password:
        raise HTTPException(
            status_code=400,
            detail="Current password is required"
        )

    if not new_password:
        raise HTTPException(
            status_code=400,
            detail="New password is required"
        )

    if len(new_password) < 6:
        raise HTTPException(
            status_code=400,
            detail="New password must be at least 6 characters"
        )

    if current_password == new_password:
        raise HTTPException(
            status_code=400,
            detail="New password must be different from current password"
        )

    conn = connect_db()
    cur = conn.cursor()

    try:

        # ==================================================
        # STEP 1: FIND USER ACCOUNT
        # ==================================================

        cur.execute("""
            SELECT
                username,
                password,
                role,
                active
            FROM users
            WHERE LOWER(TRIM(username))
                  = LOWER(TRIM(%s))
            LIMIT 1
        """, (username,))

        user = cur.fetchone()

        if not user:
            raise HTTPException(
                status_code=404,
                detail="User account not found"
            )

        db_username = str(
            user[0] or ""
        ).strip()

        stored_password = user[1]
        role = user[2]
        active = user[3]

        # ==================================================
        # STEP 2: ACCOUNT STATUS
        # ==================================================

        if active == 0:
            raise HTTPException(
                status_code=403,
                detail="Account Disabled"
            )

        # ==================================================
        # STEP 3: VERIFY CURRENT PASSWORD
        # ==================================================

        if not verify_password(
            current_password,
            stored_password
        ):
            raise HTTPException(
                status_code=401,
                detail="Current password is incorrect"
            )

        # ==================================================
        # STEP 4: CREATE NEW PASSWORD HASH
        # ==================================================

        new_password_hash = hash_password(
            new_password
        )

        # ==================================================
        # STEP 5: UPDATE USERS TABLE
        # ==================================================

        cur.execute("""
            UPDATE users
            SET password = %s
            WHERE LOWER(TRIM(username))
                  = LOWER(TRIM(%s))
        """, (
            new_password_hash,
            db_username
        ))

        if cur.rowcount != 1:
            raise HTTPException(
                status_code=500,
                detail="Password update failed"
            )

        conn.commit()

        # ==================================================
        # DEBUG LOG
        # ==================================================

        print("\n" + "=" * 70)
        print("🔐 PASSWORD CHANGED")
        print(
            f"   Username : {db_username}"
        )
        print(
            f"   Role     : {role}"
        )
        print("=" * 70)

        return {
            "status": "success",
            "message": "Password changed successfully",
            "username": db_username
        }

    except HTTPException:
        conn.rollback()
        raise

    except Exception as e:

        conn.rollback()

        print(
            "❌ CHANGE PASSWORD ERROR:",
            e
        )

        raise HTTPException(
            status_code=500,
            detail=f"Password change failed: {str(e)}"
        )

    finally:
        release_db(conn)

# ======================================================
# FACULTY WORKLOAD
# Returns ONLY departments and semesters assigned
# to the logged-in faculty
# ======================================================

@app.get("/faculty-workload")
def get_faculty_workload(faculty_id: str):

    faculty_id = str(faculty_id or "").strip()

    if not faculty_id:
        raise HTTPException(
            status_code=400,
            detail="faculty_id is required"
        )

    conn = connect_db()
    cur = conn.cursor()

    try:

        # ======================================================
        # AUTHORITATIVE SOURCE:
        # timetable_slots
        #
        # This ensures EVERY faculty gets workload according
        # to the actual timetable, regardless of whether
        # faculty_subject_map is correctly populated.
        # ======================================================

        cur.execute("""
            SELECT DISTINCT
                TRIM(t.department) AS department,
                TRIM(t.semester) AS semester
            FROM timetable_slots t
            WHERE LOWER(TRIM(t.faculty_id))
                  = LOWER(TRIM(%s))

              AND t.faculty_id IS NOT NULL
              AND TRIM(t.faculty_id) <> ''

              AND t.department IS NOT NULL
              AND TRIM(t.department) <> ''

              AND t.semester IS NOT NULL
              AND TRIM(t.semester) <> ''

            ORDER BY
                TRIM(t.department),
                TRIM(t.semester)
        """, (
            faculty_id,
        ))

        rows = cur.fetchall()

        result = [
            {
                "department": str(row[0]).strip(),
                "semester": str(row[1]).strip()
            }
            for row in rows
            if row[0] and row[1]
        ]

        print(
            "📚 FACULTY WORKLOAD API → "
            f"Faculty={faculty_id} | "
            f"Workload={result}"
        )

        return {
            "status": "success",
            "faculty_id": faculty_id,
            "workload": result
        }

    except Exception as e:

        print(
            "❌ GET /faculty-workload ERROR:",
            e
        )

        raise HTTPException(
            status_code=500,
            detail=(
                "Failed to load faculty workload: "
                f"{str(e)}"
            )
        )

    finally:
        release_db(conn)

# ======================================================
# PRACTICAL MARKS — SUBJECTS
# ======================================================
#
# Practical subjects are resolved from timetable_slots, the
# same authoritative faculty-assignment source used by the
# faculty workload API.
#
# This endpoint is intentionally separate from attendance.
# ======================================================

@app.get("/practical-subjects")
def get_practical_subjects(
    faculty_id: str,
    department: str,
    semester: str,
):

    faculty_id = str(faculty_id or "").strip()
    department = str(department or "").strip()
    semester = str(semester or "").strip()

    if not faculty_id:
        raise HTTPException(
            status_code=400,
            detail="faculty_id is required"
        )

    if not department:
        raise HTTPException(
            status_code=400,
            detail="department is required"
        )

    if not semester:
        raise HTTPException(
            status_code=400,
            detail="semester is required"
        )

    conn = connect_db()
    cur = conn.cursor()

    try:

        cur.execute("""
            SELECT DISTINCT
                TRIM(t.subject_id) AS subject_id,
                COALESCE(
                    NULLIF(TRIM(s.subject_name), ''),
                    TRIM(t.subject_id)
                ) AS subject_name,
                COALESCE(
                    NULLIF(TRIM(s.type), ''),
                    NULLIF(TRIM(t.type), ''),
                    'LAB'
                ) AS subject_type,
                TRIM(t.section) AS section
            FROM timetable_slots t
            LEFT JOIN subjects s
                ON LOWER(TRIM(s.subject_id))
                 = LOWER(TRIM(t.subject_id))
            WHERE LOWER(TRIM(t.faculty_id))
                  = LOWER(TRIM(%s))
              AND LOWER(TRIM(t.department))
                  = LOWER(TRIM(%s))
              AND LOWER(TRIM(t.semester))
                  = LOWER(TRIM(%s))
              AND t.subject_id IS NOT NULL
              AND TRIM(t.subject_id) <> ''
              AND (
                    UPPER(TRIM(COALESCE(t.type, '')))
                        IN ('LAB', 'PRACTICAL', 'PRACTICALS', 'WORKSHOP')
                    OR
                    UPPER(TRIM(t.subject_id)) LIKE '%%_P'
                    OR
                    UPPER(TRIM(COALESCE(s.type, '')))
                        IN ('LAB', 'PRACTICAL', 'PRACTICALS', 'WORKSHOP')
                  )
            ORDER BY
                TRIM(t.subject_id),
                TRIM(t.section)
        """, (
            faculty_id,
            department,
            semester,
        ))

        rows = cur.fetchall()

        subjects = {}

        for row in rows:
            subject_id = str(row[0] or '').strip()
            subject_name = str(row[1] or subject_id).strip()
            subject_type = str(row[2] or 'LAB').strip()
            section = str(row[3] or '').strip()

            if not subject_id:
                continue

            item = subjects.setdefault(
                subject_id,
                {
                    "subject_id": subject_id,
                    "subject_name": subject_name,
                    "type": subject_type,
                    "sections": [],
                },
            )

            if section and section not in item["sections"]:
                item["sections"].append(section)

        result = list(subjects.values())

        for item in result:
            item["sections"].sort()

        print(
            "📚 PRACTICAL SUBJECTS API → "
            f"Faculty={faculty_id} | "
            f"Department={department} | "
            f"Semester={semester} | "
            f"Subjects={len(result)}"
        )

        return {
            "status": "success",
            "faculty_id": faculty_id,
            "department": department,
            "semester": semester,
            "subjects": result,
        }

    except Exception as e:

        print(
            "❌ GET /practical-subjects ERROR:",
            str(e)
        )

        raise HTTPException(
            status_code=500,
            detail=f"Failed to load practical subjects: {str(e)}"
        )

    finally:
        release_db(conn)


# ======================================================
# CLASS TEST — THEORY SUBJECTS
# ======================================================
#
# Class Tests are only for THEORY subjects.
#
# Faculty assignment comes from timetable_slots.
# Section is NOT used here.
# ======================================================

@app.get("/class-test-subjects")
def get_class_test_subjects(
    faculty_id: str,
    department: str,
    semester: str,
):
    faculty_id = str(faculty_id or "").strip()
    department = str(department or "").strip()
    semester = str(semester or "").strip()

    if not faculty_id:
        raise HTTPException(
            status_code=400,
            detail="faculty_id is required",
        )

    if not department:
        raise HTTPException(
            status_code=400,
            detail="department is required",
        )

    if not semester:
        raise HTTPException(
            status_code=400,
            detail="semester is required",
        )

    conn = connect_db()
    cur = conn.cursor()

    try:
        cur.execute("""
            SELECT DISTINCT
                TRIM(t.subject_id) AS subject_id,

                COALESCE(
                    NULLIF(TRIM(s.subject_name), ''),
                    TRIM(t.subject_id)
                ) AS subject_name,

                COALESCE(
                    NULLIF(TRIM(s.type), ''),
                    NULLIF(TRIM(t.type), ''),
                    'THEORY'
                ) AS subject_type

            FROM timetable_slots t

            LEFT JOIN subjects s
                ON LOWER(TRIM(s.subject_id))
                 = LOWER(TRIM(t.subject_id))

            WHERE LOWER(TRIM(t.faculty_id))
                    = LOWER(TRIM(%s))

              AND LOWER(TRIM(t.department))
                    = LOWER(TRIM(%s))

              AND LOWER(TRIM(t.semester))
                    = LOWER(TRIM(%s))

              AND t.subject_id IS NOT NULL

              AND TRIM(t.subject_id) <> ''

              -- ONLY THEORY SUBJECTS
              AND UPPER(
                    TRIM(
                        COALESCE(
                            s.type,
                            t.type,
                            'THEORY'
                        )
                    )
                  ) NOT IN (
                      'LAB',
                      'PRACTICAL',
                      'PRACTICALS',
                      'WORKSHOP'
                  )

              -- Do not include subjects explicitly
              -- identified as practical by _P.
              AND UPPER(TRIM(t.subject_id))
                    NOT LIKE '%%_P'

            ORDER BY
                TRIM(t.subject_id)
        """, (
            faculty_id,
            department,
            semester,
        ))

        rows = cur.fetchall()

        subjects = []

        seen = set()

        for row in rows:
            subject_id = str(
                row[0] or ""
            ).strip()

            if not subject_id:
                continue

            # Extra duplicate protection.
            key = subject_id.lower()

            if key in seen:
                continue

            seen.add(key)

            subjects.append({
                "subject_id": subject_id,
                "subject_name": str(
                    row[1] or subject_id
                ).strip(),
                "type": str(
                    row[2] or "THEORY"
                ).strip(),
            })

        print(
            "📚 CLASS TEST THEORY SUBJECTS → "
            f"Faculty={faculty_id} | "
            f"Department={department} | "
            f"Semester={semester} | "
            f"Subjects={len(subjects)}"
        )

        return {
            "status": "success",
            "faculty_id": faculty_id,
            "department": department,
            "semester": semester,
            "subjects": subjects,
        }

    except Exception as e:
        print(
            "❌ CLASS TEST SUBJECTS ERROR:",
            e,
        )

        raise HTTPException(
            status_code=500,
            detail=(
                "Failed to load class test subjects: "
                f"{str(e)}"
            ),
        )

    finally:
        release_db(conn)

# ======================================================
# PRACTICAL MARKS — COMMON HELPERS
# ======================================================

def _practical_scheme(semester: str):
    """
    Server-side curriculum rules.

    1st + 2nd semester -> N-2026
        Performance /30
        Report /5
        Viva /10
        Attendance /5 (automatic)
        Total /50

    3rd semester onward -> N-2022
        Performance /24
        Report /8
        Viva /8
        Total /40
    """

    normalized = str(semester or "").strip().lower()

    is_n2026 = normalized in {
        "1st semester",
        "2nd semester",
        "1st",
        "2nd",
    }

    if is_n2026:
        return {
            "scheme": "N-2026",
            "performance_max": 30,
            "report_max": 5,
            "viva_max": 10,
            "attendance_max": 5,
            "total_max": 50,
            "has_attendance": True,
        }

    return {
        "scheme": "N-2022",
        "performance_max": 24,
        "report_max": 8,
        "viva_max": 8,
        "attendance_max": 0,
        "total_max": 40,
        "has_attendance": False,
    }


def _verify_practical_faculty_assignment(
    cur,
    faculty_id: str,
    department: str,
    semester: str,
    subject_id: str,
    section: Optional[str] = None,
    group: Optional[str] = None,
):
    """
    Verify that the selected practical subject is assigned to the
    logged-in faculty.

    Practical Marks supports two independent selector modes:

        Normal faculty:
            Section A / Section B

        Workshop faculty:
            Group 1 / Group 2 / Group 3

    The faculty assignment itself is authoritative from timetable_slots.
    For normal Section mode, the selected section is also verified.
    For Workshop Group mode, the workshop group is a student grouping
    and is therefore NOT compared with timetable_slots.section.
    """

    faculty_id = str(faculty_id or "").strip()
    department = str(department or "").strip()
    semester = str(semester or "").strip()
    subject_id = str(subject_id or "").strip()
    section = str(section or "").strip()
    group = str(group or "").strip()

    if section and group:
        raise HTTPException(
            status_code=400,
            detail="Only one of section or group may be supplied."
        )

    if not section and not group:
        raise HTTPException(
            status_code=400,
            detail="Either section or group is required."
        )

    # ----------------------------------------------------------
    # Workshop Group mode
    # ----------------------------------------------------------
    if group:
        cur.execute("""
            SELECT 1
            FROM timetable_slots t
            WHERE LOWER(TRIM(t.faculty_id))
                    = LOWER(TRIM(%s))
              AND LOWER(TRIM(t.department))
                    = LOWER(TRIM(%s))
              AND LOWER(TRIM(t.semester))
                    = LOWER(TRIM(%s))
              AND LOWER(TRIM(t.subject_id))
                    = LOWER(TRIM(%s))
              AND t.subject_id IS NOT NULL
              AND TRIM(t.subject_id) <> ''
              AND (
                    UPPER(TRIM(COALESCE(t.type, '')))
                        IN ('LAB', 'PRACTICAL', 'PRACTICALS', 'WORKSHOP')
                    OR
                    UPPER(TRIM(t.subject_id)) LIKE '%%_P'
                  )
            LIMIT 1
        """, (
            faculty_id,
            department,
            semester,
            subject_id,
        ))

        if cur.fetchone() is None:
            raise HTTPException(
                status_code=403,
                detail=(
                    "Selected practical subject is not assigned "
                    "to this faculty."
                )
            )

        return

    # ----------------------------------------------------------
    # Normal Section mode
    # ----------------------------------------------------------
    cur.execute("""
        SELECT 1
        FROM timetable_slots t
        WHERE LOWER(TRIM(t.faculty_id))
                = LOWER(TRIM(%s))
          AND LOWER(TRIM(t.department))
                = LOWER(TRIM(%s))
          AND LOWER(TRIM(t.semester))
                = LOWER(TRIM(%s))
          AND LOWER(TRIM(t.subject_id))
                = LOWER(TRIM(%s))
          AND LOWER(TRIM(COALESCE(t.section, '')))
                = LOWER(TRIM(%s))
          AND t.subject_id IS NOT NULL
          AND TRIM(t.subject_id) <> ''
          AND (
                UPPER(TRIM(COALESCE(t.type, '')))
                    IN ('LAB', 'PRACTICAL', 'PRACTICALS', 'WORKSHOP')
                OR
                UPPER(TRIM(t.subject_id)) LIKE '%%_P'
              )
        LIMIT 1
    """, (
        faculty_id,
        department,
        semester,
        subject_id,
        section,
    ))

    if cur.fetchone() is None:
        raise HTTPException(
            status_code=403,
            detail=(
                "Selected practical subject/section is not assigned "
                "to this faculty."
            )
        )


def _practical_attendance_map(
    cur,
    semester: str,
    subject_id: str,
    max_marks: int,
    section: Optional[str] = None,
    group: Optional[str] = None,
):
    """
    Automatic N-2026 practical attendance marks.

    Source of truth:
        attendance_daily

    The selector is important because attendance_daily stores the
    selected class grouping in its `section` column:

        Normal practical:
            section = A / B

        Workshop practical:
            section = Group 1 / Group 2 / Group 3

    Therefore attendance is calculated only for the selected
    Section/Group instead of accidentally combining all groups.
    """

    if max_marks <= 0:
        return {}

    section = str(section or "").strip()
    group = str(group or "").strip()

    if section and group:
        raise HTTPException(
            status_code=400,
            detail="Only one of section or group may be supplied."
        )

    selector = group or section

    if not selector:
        raise HTTPException(
            status_code=400,
            detail="Either section or group is required."
        )

    cur.execute("""
        SELECT
            a.sbrn,
            COUNT(*) AS delivered,
            SUM(
                CASE
                    WHEN a.attended = 1 THEN 1
                    ELSE 0
                END
            ) AS attended
        FROM attendance_daily a
        WHERE LOWER(TRIM(a.semester))
                = LOWER(TRIM(%s))
          AND (
                UPPER(TRIM(COALESCE(a.subject_id, '')))
                    = UPPER(TRIM(%s))
                OR
                UPPER(TRIM(COALESCE(a.subject, '')))
                    = UPPER(TRIM(%s))
              )
          AND LOWER(TRIM(COALESCE(a.section, '')))
                = LOWER(TRIM(%s))
        GROUP BY a.sbrn
    """, (
        semester,
        subject_id,
        subject_id,
        selector,
    ))

    result = {}

    for row in cur.fetchall():
        sbrn = str(row[0] or "").strip()

        if not sbrn:
            continue

        try:
            delivered = float(row[1] or 0)
            attended = float(row[2] or 0)
        except (TypeError, ValueError):
            result[sbrn] = 0.0
            continue

        if delivered <= 0:
            result[sbrn] = 0.0
            continue

        percentage = attended / delivered

        # Keep percentage safely between 0% and 100%.
        percentage = max(0.0, min(percentage, 1.0))

        marks = round(
            percentage * float(max_marks),
            2,
        )

        result[sbrn] = max(
            0.0,
            min(marks, float(max_marks)),
        )

    return result


@app.get("/practical-marks")
def get_practical_marks(
    faculty_id: str,
    department: str,
    semester: str,
    subject_id: str,
    group: Optional[str] = Query(default=None),
    section: Optional[str] = Query(default=None),
    practical_number: str = "",
):
    """
    Load Practical Marks for either:

        Normal faculty  -> Section A/B
        Workshop staff  -> Group 1/2/3

    Exactly one selector is required.
    """

    faculty_id = str(faculty_id or "").strip()
    department = str(department or "").strip()
    semester = str(semester or "").strip()
    subject_id = str(subject_id or "").strip()
    group = str(group or "").strip()
    section = str(section or "").strip()
    practical_number = str(practical_number or "").strip()

    if not all([
        faculty_id,
        department,
        semester,
        subject_id,
        practical_number,
    ]):
        raise HTTPException(
            status_code=400,
            detail=(
                "faculty_id, department, semester, subject_id and "
                "practical_number are required"
            )
        )

    if bool(group) == bool(section):
        raise HTTPException(
            status_code=400,
            detail="Exactly one of group or section is required."
        )

    allowed_practicals = {
        f"Practical {i}" for i in range(1, 16)
    }

    if practical_number not in allowed_practicals:
        raise HTTPException(
            status_code=400,
            detail="practical_number must be Practical 1 through Practical 15"
        )

    conn = connect_db()
    cur = conn.cursor()

    try:

        _verify_practical_faculty_assignment(
            cur,
            faculty_id,
            department,
            semester,
            subject_id,
            section=section or None,
            group=group or None,
        )

        scheme = _practical_scheme(semester)

        performance_type = (
            f"{practical_number} – Practical Performance"
        )
        report_type = (
            f"{practical_number} – Practical Report"
        )
        viva_type = (
            f"{practical_number} – Practical Viva"
        )

        # ----------------------------------------------------------
        # Student selector
        # ----------------------------------------------------------
        # Normal faculty -> students.section
        # Workshop staff -> students.student_group
        # ----------------------------------------------------------
        student_selector_column = (
            "student_group" if group else "section"
        )
        student_selector_value = group or section

        cur.execute(f"""
            SELECT
                s.sbrn,
                s.name,
                MAX(
                    CASE
                        WHEN em.exam_type = %s
                        THEN em.marks
                    END
                ) AS performance,
                MAX(
                    CASE
                        WHEN em.exam_type = %s
                        THEN em.marks
                    END
                ) AS report,
                MAX(
                    CASE
                        WHEN em.exam_type = %s
                        THEN em.marks
                    END
                ) AS viva
            FROM students s
            LEFT JOIN exam_marks em
                ON em.sbrn = s.sbrn
               AND LOWER(TRIM(em.semester))
                    = LOWER(TRIM(%s))
               AND LOWER(TRIM(em.subject_id))
                    = LOWER(TRIM(%s))
               AND em.exam_type IN (%s, %s, %s)
            WHERE LOWER(TRIM(COALESCE(s.department, '')))
                    = LOWER(TRIM(%s))
              AND LOWER(TRIM(COALESCE(s.semester, '')))
                    = LOWER(TRIM(%s))
              AND LOWER(TRIM(COALESCE(s.{student_selector_column}, '')))
                    = LOWER(TRIM(%s))
              AND COALESCE(s.status_locked, 0) = 0
              AND UPPER(TRIM(COALESCE(s.academic_status, 'ACTIVE')))
                    = 'ACTIVE'
            GROUP BY
                s.sbrn,
                s.name
            ORDER BY
                s.sbrn
        """, (
            performance_type,
            report_type,
            viva_type,
            semester,
            subject_id,
            performance_type,
            report_type,
            viva_type,
            department,
            semester,
            student_selector_value,
        ))

        rows = cur.fetchall()

        attendance_map = {}

        if scheme["has_attendance"]:
            attendance_map = _practical_attendance_map(
                cur,
                semester,
                subject_id,
                scheme["attendance_max"],
                section=section or None,
                group=group or None,
            )

        result = []

        for row in rows:
            sbrn = str(row[0] or "").strip()

            try:
                performance = (
                    int(row[2]) if row[2] is not None else None
                )
            except (TypeError, ValueError):
                performance = None

            try:
                report = (
                    int(row[3]) if row[3] is not None else None
                )
            except (TypeError, ValueError):
                report = None

            try:
                viva = (
                    int(row[4]) if row[4] is not None else None
                )
            except (TypeError, ValueError):
                viva = None

            attendance = (
                float(attendance_map.get(sbrn, 0.0))
                if scheme["has_attendance"]
                else 0.0
            )

            total = round(
                float(performance or 0)
                + float(report or 0)
                + float(viva or 0)
                + attendance,
                2,
            )

            result.append({
                "sbrn": sbrn,
                "name": row[1],
                "performance": performance,
                "report": report,
                "viva": viva,
                "attendance": attendance,
                "total": total,
            })

        selector_label = (
            f"Group={group}" if group
            else f"Section={section}"
        )

        print(
            "📊 PRACTICAL MARKS LOAD → "
            f"Faculty={faculty_id} | "
            f"Department={department} | "
            f"Semester={semester} | "
            f"Subject={subject_id} | "
            f"{selector_label} | "
            f"Practical={practical_number} | "
            f"Rows={len(result)}"
        )

        return {
            "status": "success",
            "faculty_id": faculty_id,
            "department": department,
            "semester": semester,
            "subject_id": subject_id,
            "group": group or None,
            "section": section or None,
            "practical_number": practical_number,
            **scheme,
            "students": result,
        }

    except HTTPException:
        raise

    except Exception as e:

        print(
            "❌ GET /practical-marks ERROR:",
            str(e)
        )

        raise HTTPException(
            status_code=500,
            detail=f"Failed to load practical marks: {str(e)}"
        )

    finally:
        release_db(conn)


# ======================================================
# SAVE PRACTICAL MARKS
# ======================================================

@app.post("/practical-marks")
def save_practical_marks(
    payload: dict = Body(...),
):

    if not isinstance(payload, dict):
        raise HTTPException(
            status_code=400,
            detail="Invalid practical marks payload"
        )

    faculty_id = str(payload.get("faculty_id") or "").strip()
    department = str(payload.get("department") or "").strip()
    semester = str(payload.get("semester") or "").strip()
    subject_id = str(payload.get("subject_id") or "").strip()
    group = str(payload.get("group") or "").strip()
    section = str(payload.get("section") or "").strip()
    practical_number = str(
        payload.get("practical_number") or ""
    ).strip()
    records = payload.get("students")

    if not all([
        faculty_id,
        department,
        semester,
        subject_id,
        practical_number,
    ]):
        raise HTTPException(
            status_code=400,
            detail=(
                "faculty_id, department, semester, subject_id and "
                "practical_number are required"
            )
        )

    if bool(group) == bool(section):
        raise HTTPException(
            status_code=400,
            detail="Exactly one of group or section is required."
        )

    if practical_number not in {
        f"Practical {i}" for i in range(1, 16)
    }:
        raise HTTPException(
            status_code=400,
            detail="practical_number must be Practical 1 through Practical 15"
        )

    if not isinstance(records, list):
        raise HTTPException(
            status_code=400,
            detail="students must be a list"
        )

    conn = connect_db()
    cur = conn.cursor()

    try:

        _verify_practical_faculty_assignment(
            cur,
            faculty_id,
            department,
            semester,
            subject_id,
            section=section or None,
            group=group or None,
        )

        scheme = _practical_scheme(semester)

        limits = {
            "performance": scheme["performance_max"],
            "report": scheme["report_max"],
            "viva": scheme["viva_max"],
        }

        performance_type = (
            f"{practical_number} – Practical Performance"
        )
        report_type = (
            f"{practical_number} – Practical Report"
        )
        viva_type = (
            f"{practical_number} – Practical Viva"
        )

        exam_types = [
            ("performance", performance_type, limits["performance"]),
            ("report", report_type, limits["report"]),
            ("viva", viva_type, limits["viva"]),
        ]

        now = datetime.now()
        exam_date = now.date().isoformat()

        saved_components = 0
        saved_students = 0

        for item in records:

            if not isinstance(item, dict):
                raise HTTPException(
                    status_code=400,
                    detail="Each student record must be an object"
                )

            sbrn = str(item.get("sbrn") or "").strip()

            if not sbrn:
                raise HTTPException(
                    status_code=400,
                    detail="Student SBRN is required"
                )

            # --------------------------------------------------
            # Student authorization / active-status validation
            # --------------------------------------------------
            # Normal faculty validates students.section.
            # Workshop faculty validates students.student_group.
            student_selector_column = (
                "student_group" if group else "section"
            )
            student_selector_value = group or section
            selector_label = (
                "group" if group else "section"
            )

            cur.execute(f"""
                SELECT 1
                FROM students
                WHERE LOWER(TRIM(sbrn)) = LOWER(TRIM(%s))
                  AND LOWER(TRIM(COALESCE(department, '')))
                        = LOWER(TRIM(%s))
                  AND LOWER(TRIM(COALESCE(semester, '')))
                        = LOWER(TRIM(%s))
                  AND LOWER(TRIM(COALESCE({student_selector_column}, '')))
                        = LOWER(TRIM(%s))
                  AND COALESCE(status_locked, 0) = 0
                  AND UPPER(TRIM(COALESCE(academic_status, 'ACTIVE')))
                        = 'ACTIVE'
                LIMIT 1
            """, (
                sbrn,
                department,
                semester,
                student_selector_value,
            ))

            if cur.fetchone() is None:
                raise HTTPException(
                    status_code=403,
                    detail=(
                        f"Student {sbrn} is not an active student "
                        f"of the selected {selector_label}."
                    )
                )

            student_has_component = False

            for key, full_exam_type, max_marks in exam_types:

                raw_value = item.get(key)

                # Null/blank explicitly clears the saved component.
                if raw_value is None or str(raw_value).strip() == "":
                    cur.execute("""
                        DELETE FROM exam_marks
                        WHERE LOWER(TRIM(sbrn)) = LOWER(TRIM(%s))
                          AND LOWER(TRIM(semester)) = LOWER(TRIM(%s))
                          AND LOWER(TRIM(exam_type)) = LOWER(TRIM(%s))
                          AND LOWER(TRIM(COALESCE(subject_id, '')))
                                = LOWER(TRIM(%s))
                    """, (
                        sbrn,
                        semester,
                        full_exam_type,
                        subject_id,
                    ))
                    continue

                try:
                    numeric = float(raw_value)
                except (TypeError, ValueError):
                    raise HTTPException(
                        status_code=400,
                        detail=(
                            f"Invalid {key} marks for {sbrn}."
                        )
                    )

                if not numeric.is_integer():
                    raise HTTPException(
                        status_code=400,
                        detail=(
                            f"{key.title()} marks must be a whole number "
                            f"for {sbrn}."
                        )
                    )

                marks = int(numeric)

                if marks < 0 or marks > max_marks:
                    raise HTTPException(
                        status_code=400,
                        detail=(
                            f"{key.title()} marks must be 0–{max_marks} "
                            f"for {sbrn}."
                        )
                    )

                # --------------------------------------------------
                # Existing desktop-aligned storage:
                # exam_marks(sbrn, semester, exam_type, subject_id)
                # --------------------------------------------------
                # The current PostgreSQL exam_marks table does not rely on
                # a UNIQUE constraint for this logical key, so use an
                # explicit lookup + UPDATE/INSERT. This also avoids creating
                # duplicate practical records.
                cur.execute("""
                    SELECT id, version
                    FROM exam_marks
                    WHERE LOWER(TRIM(sbrn)) = LOWER(TRIM(%s))
                      AND LOWER(TRIM(semester)) = LOWER(TRIM(%s))
                      AND LOWER(TRIM(exam_type)) = LOWER(TRIM(%s))
                      AND LOWER(TRIM(COALESCE(subject_id, '')))
                            = LOWER(TRIM(%s))
                    ORDER BY id DESC
                    LIMIT 1
                """, (
                    sbrn,
                    semester,
                    full_exam_type,
                    subject_id,
                ))

                existing = cur.fetchone()

                if existing is not None:
                    cur.execute("""
                        UPDATE exam_marks
                        SET
                            marks = %s,
                            max_marks = %s,
                            exam_date = %s,
                            last_updated = %s,
                            version = COALESCE(version, 0) + 1,
                            sync_pending = 0
                        WHERE id = %s
                    """, (
                        marks,
                        max_marks,
                        exam_date,
                        now,
                        existing[0],
                    ))
                else:
                    # --------------------------------------------------
                    # SAFE PostgreSQL ID ALLOCATION
                    #
                    # exam_marks.id is only a cloud-side surrogate ID.
                    # Local SQLite IDs must NEVER be copied here.
                    #
                    # Older imports/synchronization can leave the
                    # PostgreSQL sequence behind MAX(id), so do not rely
                    # on the sequence for this insert.
                    #
                    # The transaction advisory lock makes MAX(id)+1 safe
                    # when two Faculty App saves happen concurrently.
                    # --------------------------------------------------
                    cur.execute("""
                        SELECT pg_advisory_xact_lock(7465321)
                    """)

                    cur.execute("""
                        SELECT COALESCE(MAX(id), 0) + 1
                        FROM exam_marks
                    """)

                    next_id_row = cur.fetchone()

                    if not next_id_row or next_id_row[0] is None:
                        next_id = 1
                    else:
                        next_id = int(next_id_row[0])

                    cur.execute("""
                        INSERT INTO exam_marks
                            (
                                id,
                                sbrn,
                                semester,
                                exam_type,
                                subject_id,
                                marks,
                                max_marks,
                                exam_date,
                                last_updated,
                                version,
                                sync_pending
                            )
                        VALUES
                            (%s, %s, %s, %s, %s, %s, %s, %s, %s, 1, 0)
                    """, (
                        next_id,
                        sbrn,
                        semester,
                        full_exam_type,
                        subject_id,
                        marks,
                        max_marks,
                        exam_date,
                        now,
                    ))

                    # Synchronize the serial sequence with the explicit
                    # ID so future normal inserts cannot reuse this ID.
                    cur.execute("""
                        SELECT setval(
                            pg_get_serial_sequence('exam_marks', 'id'),
                            %s,
                            true
                        )
                    """, (next_id,))

                saved_components += 1
                student_has_component = True

            if student_has_component:
                saved_students += 1

        conn.commit()

        # --------------------------------------------------
        # Realtime notification
        # --------------------------------------------------
        try:
            loop = asyncio.get_running_loop()
            loop.create_task(
                broadcast_event("exam_marks")
            )
        except RuntimeError:
            pass

        selector_label = (
            f"Group={group}" if group
            else f"Section={section}"
        )

        print(
            "💾 PRACTICAL MARKS SAVED → "
            f"Faculty={faculty_id} | "
            f"Department={department} | "
            f"Semester={semester} | "
            f"Subject={subject_id} | "
            f"{selector_label} | "
            f"Practical={practical_number} | "
            f"Students={saved_students} | "
            f"Components={saved_components}"
        )

        return {
            "status": "success",
            "message": "Practical marks saved successfully",
            "faculty_id": faculty_id,
            "department": department,
            "semester": semester,
            "subject_id": subject_id,
            "group": group or None,
            "section": section or None,
            "practical_number": practical_number,
            "students_saved": saved_students,
            "components_saved": saved_components,
            **scheme,
        }

    except HTTPException:
        conn.rollback()
        raise

    except Exception as e:

        conn.rollback()

        print(
            "❌ POST /practical-marks ERROR:",
            str(e)
        )

        raise HTTPException(
            status_code=500,
            detail=f"Failed to save practical marks: {str(e)}"
        )

    finally:
        release_db(conn)


# ======================================================
# GET DEPARTMENTS
# ======================================================

@app.get("/departments")
def get_departments():

    conn = connect_db()
    cur = conn.cursor()

    try:
        cur.execute("""
            SELECT department
            FROM departments
            WHERE department IS NOT NULL
              AND TRIM(department) <> ''
            ORDER BY department
        """)

        rows = cur.fetchall()

        return [
            str(row[0]).strip()
            for row in rows
            if row[0]
        ]

    except Exception as e:
        print("❌ Failed to load departments:", e)

        raise HTTPException(
            status_code=500,
            detail=f"Failed to load departments: {str(e)}"
        )

    finally:
        release_db(conn)

# ======================================================
# GET SEMESTERS
# ======================================================

@app.get("/semesters")
def get_semesters(department: str):

    department = str(department or "").strip()

    if not department:
        raise HTTPException(
            status_code=400,
            detail="Department is required"
        )

    conn = connect_db()
    cur = conn.cursor()

    try:

        cur.execute("""
            SELECT
                semester
            FROM (
                SELECT DISTINCT
                    semester,
                    CASE
                        WHEN LOWER(TRIM(semester))
                             IN (
                                 '1',
                                 '1st',
                                 'first',
                                 'first semester',
                                 'semester 1',
                                 'sem 1',
                                 '1st semester'
                             )
                            THEN 1

                        WHEN LOWER(TRIM(semester))
                             IN (
                                 '2',
                                 '2nd',
                                 'second',
                                 'second semester',
                                 'semester 2',
                                 'sem 2',
                                 '2nd semester'
                             )
                            THEN 2

                        WHEN LOWER(TRIM(semester))
                             IN (
                                 '3',
                                 '3rd',
                                 'third',
                                 'third semester',
                                 'semester 3',
                                 'sem 3',
                                 '3rd semester'
                             )
                            THEN 3

                        WHEN LOWER(TRIM(semester))
                             IN (
                                 '4',
                                 '4th',
                                 'fourth',
                                 'fourth semester',
                                 'semester 4',
                                 'sem 4',
                                 '4th semester'
                             )
                            THEN 4

                        WHEN LOWER(TRIM(semester))
                             IN (
                                 '5',
                                 '5th',
                                 'fifth',
                                 'fifth semester',
                                 'semester 5',
                                 'sem 5',
                                 '5th semester'
                             )
                            THEN 5

                        WHEN LOWER(TRIM(semester))
                             IN (
                                 '6',
                                 '6th',
                                 'sixth',
                                 'sixth semester',
                                 'semester 6',
                                 'sem 6',
                                 '6th semester'
                             )
                            THEN 6

                        ELSE 99
                    END AS sort_order

                FROM (

                    -- ==========================================
                    -- STUDENTS
                    -- ==========================================

                    SELECT semester
                    FROM students
                    WHERE LOWER(TRIM(department))
                          = LOWER(TRIM(%s))
                      AND semester IS NOT NULL
                      AND TRIM(semester) <> ''

                    UNION

                    -- ==========================================
                    -- TIMETABLE
                    -- ==========================================

                    SELECT semester
                    FROM timetable_slots
                    WHERE LOWER(TRIM(department))
                          = LOWER(TRIM(%s))
                      AND semester IS NOT NULL
                      AND TRIM(semester) <> ''

                ) AS all_semesters

            ) AS ordered_semesters

            ORDER BY
                sort_order,
                semester
        """, (
            department,
            department
        ))

        rows = cur.fetchall()

        result = [
            str(row[0]).strip()
            for row in rows
            if row[0] is not None
            and str(row[0]).strip()
        ]

        print(
            "📚 SEMESTERS API → "
            f"Department={department} | "
            f"Semesters={result}"
        )

        return result

    except Exception as e:

        print(
            "❌ GET /semesters ERROR:"
        )

        print(
            f"Department = {department}"
        )

        print(
            f"Error = {e}"
        )

        raise HTTPException(
            status_code=500,
            detail=f"Failed to load semesters: {str(e)}"
        )

    finally:

        release_db(conn)

# ======================================================
# 🔥 EXAM MARKS SYNC
# LOCAL SQLITE → CLOUD POSTGRESQL
#
# IMPORTANT:
# ❌ NEVER COPY LOCAL SQLITE "id"
# ✅ CLOUD OWNS exam_marks.id
# ✅ LOGICAL IDENTITY:
#    sbrn + semester + exam_type + subject_id
# ======================================================

@app.post("/sync/exam_marks")
def sync_exam_marks(records: list = Body(...)):

    if not records:
        return {
            "status": "no_data",
            "rows": 0
        }

    conn = None
    cur = None

    saved_rows = 0

    try:

        conn = connect_db()
        cur = conn.cursor()

        print("\n" + "=" * 80)
        print("☁ EXAM MARKS SYNC STARTED")
        print("📦 Incoming rows:", len(records))
        print("=" * 80)

        for index, row in enumerate(records, start=1):

            if not isinstance(row, dict):
                raise HTTPException(
                    status_code=400,
                    detail=(
                        f"Invalid exam_marks row {index}: "
                        "expected object"
                    )
                )

            # ==================================================
            # REQUIRED LOGICAL IDENTITY
            # ==================================================

            sbrn = str(
                row.get("sbrn") or ""
            ).strip()

            semester = str(
                row.get("semester") or ""
            ).strip()

            exam_type = str(
                row.get("exam_type") or ""
            ).strip()

            subject_id = str(
                row.get("subject_id") or ""
            ).strip()

            if not sbrn:
                raise HTTPException(
                    status_code=400,
                    detail=(
                        f"exam_marks row {index}: "
                        "missing sbrn"
                    )
                )

            if not semester:
                raise HTTPException(
                    status_code=400,
                    detail=(
                        f"exam_marks row {index}: "
                        "missing semester"
                    )
                )

            if not exam_type:
                raise HTTPException(
                    status_code=400,
                    detail=(
                        f"exam_marks row {index}: "
                        "missing exam_type"
                    )
                )

            if not subject_id:
                raise HTTPException(
                    status_code=400,
                    detail=(
                        f"exam_marks row {index}: "
                        "missing subject_id"
                    )
                )

            # ==================================================
            # MARKS
            # ==================================================

            marks = row.get("marks")

            if marks is not None:
                try:
                    numeric_marks = float(marks)

                    if not numeric_marks.is_integer():
                        raise HTTPException(
                            status_code=400,
                            detail=(
                                f"Marks must be a whole number "
                                f"for {sbrn}."
                            )
                        )

                    marks = int(numeric_marks)

                except HTTPException:
                    raise

                except (TypeError, ValueError):
                    raise HTTPException(
                        status_code=400,
                        detail=(
                            f"Invalid marks for {sbrn}."
                        )
                    )

            # ==================================================
            # MAX MARKS
            # ==================================================

            max_marks = row.get("max_marks")

            if max_marks is not None:
                try:
                    numeric_max = float(max_marks)

                    if not numeric_max.is_integer():
                        raise HTTPException(
                            status_code=400,
                            detail=(
                                f"max_marks must be a whole number "
                                f"for {sbrn}."
                            )
                        )

                    max_marks = int(numeric_max)

                except HTTPException:
                    raise

                except (TypeError, ValueError):
                    raise HTTPException(
                        status_code=400,
                        detail=(
                            f"Invalid max_marks for {sbrn}."
                        )
                    )

            # ==================================================
            # DATE
            # ==================================================

            exam_date = row.get("exam_date")

            if exam_date is not None:
                exam_date = str(
                    exam_date
                ).strip()

                if exam_date == "":
                    exam_date = None

            # ==================================================
            # VERSION
            # ==================================================

            incoming_version = row.get("version")

            try:
                incoming_version = int(
                    incoming_version
                    if incoming_version is not None
                    else 1
                )

            except (TypeError, ValueError):
                incoming_version = 1

            if incoming_version < 1:
                incoming_version = 1

            # ==================================================
            # FIND EXISTING CLOUD RECORD
            #
            # NEVER use local SQLite id.
            # ==================================================

            cur.execute("""
                SELECT
                    id,
                    version
                FROM exam_marks
                WHERE LOWER(TRIM(sbrn))
                        = LOWER(TRIM(%s))
                  AND LOWER(TRIM(semester))
                        = LOWER(TRIM(%s))
                  AND LOWER(TRIM(exam_type))
                        = LOWER(TRIM(%s))
                  AND LOWER(TRIM(COALESCE(subject_id, '')))
                        = LOWER(TRIM(%s))
                ORDER BY id DESC
                LIMIT 1
            """, (
                sbrn,
                semester,
                exam_type,
                subject_id,
            ))

            existing = cur.fetchone()

            # ==================================================
            # UPDATE EXISTING CLOUD RECORD
            # ==================================================

            if existing is not None:

                cloud_id = existing[0]

                cloud_version = (
                    int(existing[1])
                    if existing[1] is not None
                    else 0
                )

                # ----------------------------------------------
                # Do not allow an older client version to
                # overwrite a newer Cloud version.
                # ----------------------------------------------

                if incoming_version < cloud_version:

                    print(
                        "⚠️ Skipping older exam_marks version:"
                    )

                    print(
                        f"   SBRN={sbrn} | "
                        f"Subject={subject_id} | "
                        f"Exam={exam_type} | "
                        f"Incoming={incoming_version} | "
                        f"Cloud={cloud_version}"
                    )

                    continue

                new_version = max(
                    cloud_version + 1,
                    incoming_version
                )

                cur.execute("""
                    UPDATE exam_marks
                    SET
                        marks = %s,
                        max_marks = %s,
                        exam_date = %s,
                        last_updated = CURRENT_TIMESTAMP,
                        version = %s,
                        sync_pending = 0
                    WHERE id = %s
                """, (
                    marks,
                    max_marks,
                    exam_date,
                    new_version,
                    cloud_id,
                ))

                print(
                    "✅ EXAM MARK UPDATED → "
                    f"SBRN={sbrn} | "
                    f"Subject={subject_id} | "
                    f"Exam={exam_type} | "
                    f"Version={new_version}"
                )

            # ==================================================
            # INSERT NEW CLOUD RECORD
            # ==================================================

            else:

                # ----------------------------------------------
                # Cloud-side ID allocation.
                #
                # Local SQLite ID is NEVER used.
                # ----------------------------------------------

                cur.execute("""
                    SELECT pg_advisory_xact_lock(7465321)
                """)

                cur.execute("""
                    SELECT COALESCE(MAX(id), 0) + 1
                    FROM exam_marks
                """)

                next_id_row = cur.fetchone()

                if (
                    not next_id_row
                    or next_id_row[0] is None
                ):
                    next_id = 1
                else:
                    next_id = int(
                        next_id_row[0]
                    )

                cur.execute("""
                    INSERT INTO exam_marks
                    (
                        id,
                        sbrn,
                        semester,
                        exam_type,
                        subject_id,
                        marks,
                        max_marks,
                        exam_date,
                        last_updated,
                        version,
                        sync_pending
                    )
                    VALUES
                    (
                        %s,
                        %s,
                        %s,
                        %s,
                        %s,
                        %s,
                        %s,
                        %s,
                        CURRENT_TIMESTAMP,
                        %s,
                        0
                    )
                """, (
                    next_id,
                    sbrn,
                    semester,
                    exam_type,
                    subject_id,
                    marks,
                    max_marks,
                    exam_date,
                    incoming_version,
                ))

                # ----------------------------------------------
                # Keep PostgreSQL sequence synchronized.
                # ----------------------------------------------

                cur.execute("""
                    SELECT pg_get_serial_sequence(
                        'exam_marks',
                        'id'
                    )
                """)

                sequence_row = cur.fetchone()

                if (
                    sequence_row
                    and sequence_row[0]
                ):
                    cur.execute("""
                        SELECT setval(
                            %s,
                            %s,
                            true
                        )
                    """, (
                        sequence_row[0],
                        next_id,
                    ))

                print(
                    "✅ EXAM MARK INSERTED → "
                    f"SBRN={sbrn} | "
                    f"Subject={subject_id} | "
                    f"Exam={exam_type} | "
                    f"Cloud ID={next_id} | "
                    f"Version={incoming_version}"
                )

            saved_rows += 1

        # ==================================================
        # COMMIT ONLY AFTER ALL ROWS SUCCEED
        # ==================================================

        conn.commit()

        print("\n" + "=" * 80)
        print(
            "☁ EXAM MARKS SYNC SUCCESS → "
            f"{saved_rows} row(s)"
        )
        print("=" * 80)

        return {
            "status": "success",
            "rows": saved_rows
        }

    except HTTPException:
        if conn:
            try:
                conn.rollback()
            except Exception:
                pass

        raise

    except Exception as e:

        if conn:
            try:
                conn.rollback()
            except Exception:
                pass

        print("\n" + "=" * 80)
        print("❌ EXAM MARKS SYNC FAILED")
        print("❌ ERROR:", str(e))
        print("=" * 80)

        raise HTTPException(
            status_code=500,
            detail=str(e)
        )

    finally:

        if conn:
            try:
                release_db(conn)
            except Exception:
                pass


# ======================================================
# 🔥 FACULTY SYNC (LOCAL → CLOUD)
# ======================================================

@app.post("/sync/faculty")
def sync_faculty(records: list = Body(...)):

    if not records:
        return {"status": "no_data"}

    conn = connect_db()
    cur = conn.cursor()

    query = """
    INSERT INTO faculty
    (faculty_id,name,department,mobile,email,designation,last_updated,version,is_deleted)
    VALUES
    (%(faculty_id)s,%(name)s,%(department)s,%(mobile)s,%(email)s,%(designation)s,%(last_updated)s,%(version)s,%(is_deleted)s)
    ON CONFLICT (faculty_id)
    DO UPDATE SET
        name = EXCLUDED.name,
        department = EXCLUDED.department,
        mobile = EXCLUDED.mobile,
        email = EXCLUDED.email,
        designation = EXCLUDED.designation,
        last_updated = EXCLUDED.last_updated,
        version = EXCLUDED.version,
        is_deleted = EXCLUDED.is_deleted
    WHERE faculty.version <= EXCLUDED.version;
    """

    execute_batch(cur, query, records)

    conn.commit()
    release_db(conn)

    return {"status":"success","rows":len(records)}


# ======================================================
# 🔥 FACULTY CLOUD → LOCAL
# ======================================================
@app.get("/sync/faculty")
def sync_faculty_from_cloud(since: Optional[str] = None):

    conn = connect_db()
    cur = conn.cursor()

    if since:
        cur.execute("""
            SELECT * FROM faculty
            WHERE last_updated > %s
            ORDER BY last_updated ASC
        """,(since,))
    else:
        cur.execute("SELECT * FROM faculty ORDER BY last_updated ASC")

    rows = cur.fetchall()

    columns = [d[0] for d in cur.description]

    records = []

    for r in rows:

        rec = dict(zip(columns,r))

        for k,v in rec.items():
            if hasattr(v,"isoformat"):
                rec[k] = v.isoformat()

        records.append(rec)

    release_db(conn)

    return {
        "status":"success",
        "records":records,
        "count":len(records)
    }

# ======================================================
# 🔥 SYNC TIMETABLE (LOCAL → CLOUD) – FINAL SAFE VERSION
# ======================================================

@app.post("/sync/timetable")
def sync_timetable(records: list = Body(...)):
    """
    Local → Cloud timetable synchronization.

    Subject-master rows are ensured BEFORE timetable rows are written,
    so timetable_slots.subject_id can safely satisfy its PostgreSQL
    foreign-key relationship with subjects.subject_id.

    All subject information is taken dynamically from the incoming
    timetable records.  No application subject is hard-coded.
    """

    if not records:
        return {"status": "no_data"}

    conn = connect_db()
    cur = conn.cursor()

    try:

        # ======================================================
        # FACULTY TABLE
        # ======================================================

        cur.execute("""
            CREATE TABLE IF NOT EXISTS faculty(
                faculty_id TEXT PRIMARY KEY,
                name TEXT,
                department TEXT,
                mobile TEXT,
                email TEXT,
                designation TEXT,
                username TEXT,
                last_updated TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
                version INTEGER DEFAULT 1,
                is_deleted INTEGER DEFAULT 0
            )
        """)

        cur.execute("""
            ALTER TABLE faculty
            ADD COLUMN IF NOT EXISTS username TEXT
        """)

        print("✅ Faculty username column verified")

        # ======================================================
        # NORMALIZE RECORDS
        # ======================================================

        normalized = []

        for r in records:
            if not isinstance(r, dict):
                continue

            normalized.append({
                "department": r.get("department"),
                "semester": r.get("semester"),
                "section": r.get("section"),
                "day": r.get("day"),
                "period_no": r.get("period_no"),
                "period_len": r.get("period_len"),
                "type": r.get("type"),
                "subject_id": r.get("subject_id"),
                "faculty_id": r.get("faculty_id"),
                "room": r.get("room"),
                "last_updated": (
                    r.get("last_updated")
                    or datetime.utcnow()
                ),
                "version": r.get("version", 1),
            })

        if not normalized:
            return {
                "status": "no_data",
                "rows_processed": 0
            }

        # ======================================================
        # 🔥 CRITICAL FK FIX
        #
        # Ensure all referenced subjects exist BEFORE inserting
        # timetable_slots.
        # ======================================================

        ensure_subjects_for_timetable_records(
            cur,
            normalized
        )

        # ======================================================
        # UPSERT TIMETABLE
        # ======================================================

        query = """
        INSERT INTO timetable_slots
        (
            department,
            semester,
            section,
            day,
            period_no,
            period_len,
            type,
            subject_id,
            faculty_id,
            room,
            last_updated,
            version
        )
        VALUES
        (
            %(department)s,
            %(semester)s,
            %(section)s,
            %(day)s,
            %(period_no)s,
            %(period_len)s,
            %(type)s,
            %(subject_id)s,
            %(faculty_id)s,
            %(room)s,
            %(last_updated)s,
            %(version)s
        )
        ON CONFLICT (
            department,
            semester,
            section,
            day,
            period_no
        )
        DO UPDATE SET
            period_len = EXCLUDED.period_len,
            type = EXCLUDED.type,
            subject_id = EXCLUDED.subject_id,
            faculty_id = EXCLUDED.faculty_id,
            room = EXCLUDED.room,
            last_updated = EXCLUDED.last_updated,
            version = EXCLUDED.version
        WHERE timetable_slots.version <= EXCLUDED.version;
        """

        execute_batch(
            cur,
            query,
            normalized
        )

        # One atomic transaction:
        # subject master + mapping + timetable.
        conn.commit()

        print(
            "✅ Timetable + subject master synchronization committed."
        )

        # ======================================================
        # BROADCAST REALTIME UPDATE
        # ======================================================

        try:
            loop = asyncio.get_running_loop()
            loop.create_task(
                broadcast_event("timetable_slots")
            )
        except RuntimeError:
            pass

    except Exception as e:

        conn.rollback()
        release_db(conn)

        print(
            "❌ TIMETABLE CLOUD SYNC FAILED:",
            e
        )

        raise HTTPException(
            status_code=500,
            detail=str(e)
        )

    release_db(conn)

    return {
        "status": "success",
        "rows_processed": len(normalized)
    }
# ======================================================
# 🔥 CLOUD → DESKTOP TIMETABLE SYNC (INCREMENTAL SAFE)
# ======================================================

@app.get("/sync/timetable")
def get_timetable_sync(last_sync: Optional[str] = Query(default=None)):

    conn = connect_db()
    cur = conn.cursor()

    try:

        if last_sync:
            try:
                parsed_sync = datetime.fromisoformat(last_sync)
            except Exception:
                raise HTTPException(
                    status_code=400,
                    detail="Invalid 'last_sync' timestamp format."
                )

            cur.execute("""
                SELECT department, semester, section, day,
                       period_no, period_len, type,
                       subject_id, faculty_id, room,
                       last_updated, version
                FROM timetable_slots
                WHERE last_updated > %s
                ORDER BY last_updated ASC
            """, (parsed_sync,))
        else:
            cur.execute("""
                SELECT department, semester, section, day,
                       period_no, period_len, type,
                       subject_id, faculty_id, room,
                       last_updated, version
                FROM timetable_slots
                ORDER BY last_updated ASC
            """)

        rows = cur.fetchall()

    except Exception as e:
        release_db(conn)
        raise HTTPException(status_code=500, detail=str(e))

    release_db(conn)

    data = [
        {
            "department": r[0],
            "semester": r[1],
            "section": r[2],
            "day": r[3],
            "period_no": r[4],
            "period_len": r[5],
            "type": r[6],
            "subject_id": r[7],
            "faculty_id": r[8],
            "room": r[9],
            "last_updated": r[10].isoformat() if r[10] else None,
            "version": r[11]
        }
        for r in rows
    ]

    latest_sync = None
    if rows:
        latest_sync = rows[-1][10].isoformat()

    return {
        "status": "success",
        "count": len(data),
        "latest_sync": latest_sync,
        "records": data
    }

# ======================================================
# GET TIMETABLE
# ======================================================

@app.get("/timetable")
def get_timetable(department: str, semester: str, day: str):

    conn = connect_db()
    cur = conn.cursor()

    cur.execute("""
        SELECT section, period_no, subject_id, faculty_id, room
        FROM timetable_slots
        WHERE LOWER(department)=LOWER(%s)
          AND LOWER(semester)=LOWER(%s)
          AND LOWER(day)=LOWER(%s)
        ORDER BY period_no
    """, (department, semester, day))

    rows = cur.fetchall()
    release_db(conn)

    return [
        {
            "section": r[0],
            "period_no": r[1],
            "subject_id": r[2],
            "faculty_id": r[3],
            "room": r[4]
        }
        for r in rows
    ]


# ======================================================
# SUBJECTS BY DATE
# FACULTY MAPPED SUBJECTS ONLY
# ======================================================
# ======================================================
# SUBJECTS BY DATE
# EFFECTIVE FACULTY SUBJECTS
# NORMAL + LEAVE + SUBSTITUTE
# ======================================================

@app.get("/subjects-by-date")
def get_subjects_by_date(
    department: str,
    semester: str,
    date: str,
    faculty_id: str
):
    """
    Return EFFECTIVE subjects for a faculty on a particular date.

    ============================================================
    NORMAL
    ============================================================

    Faculty gets normal subjects from:

        faculty_subject_map
                    +
        timetable_slots

    ============================================================
    LEAVE
    ============================================================

    If the logged-in faculty is the original faculty and
    that faculty is on leave for a particular period/section,
    that normal period is removed.

    ============================================================
    SUBSTITUTE
    ============================================================

    If the logged-in faculty is the substitute_faculty_id
    for a faculty_leave_substitute record, the ORIGINAL
    faculty's subject/period/section is added.

    IMPORTANT:

        The substitute teaches the ORIGINAL class.

    Therefore:

        original subject_id
        original subject_name

    are returned for the substitute attendance entry.

    substitute_subject_id is NOT used to replace the
    original subject.

    ============================================================
    SUBSTITUTE FLAG
    ============================================================

    Normal:

        "is_substitute": False

    Substitute:

        "is_substitute": True

    Flutter can therefore display:

        Normal:
            Physics (PHY1)

        Substitute:
            *Physics (PHY1)

    ============================================================
    IMPORTANT
    ============================================================

    timetable_slots is NEVER modified.

    faculty_leave_substitute acts only as an
    effective timetable override layer.

    ============================================================
    CRITICAL DUPLICATE RULE
    ============================================================

    A faculty can have:

        Physics P2  -> NORMAL
        Physics P3  -> SUBSTITUTE

    Even though both have the same subject_id,

        PHY1

    they MUST remain two separate attendance entries.

    Therefore the logical identity includes:

        subject_id
        period_no
        section
        is_substitute

    and final grouping includes:

        subject_id
        is_substitute
    """

    conn = connect_db()
    cur = conn.cursor()

    try:

        # ============================================================
        # 1. BASIC DATE VALIDATION
        # ============================================================

        try:
            parsed_date = datetime.strptime(
                date,
                "%Y-%m-%d"
            ).date()

        except Exception:
            raise HTTPException(
                status_code=400,
                detail="Invalid date format. Use YYYY-MM-DD"
            )

        # ------------------------------------------------------------
        # NORMALIZE INPUTS
        # ------------------------------------------------------------

        faculty_id = str(
            faculty_id or ""
        ).strip()

        department = str(
            department or ""
        ).strip()

        semester = str(
            semester or ""
        ).strip()

        # ------------------------------------------------------------
        # FACULTY ID IS REQUIRED
        # ------------------------------------------------------------

        if not faculty_id:
            return []

        # ============================================================
        # 2. CHECK WORKING DAY
        # ============================================================

        try:

            if not is_working_day(
                parsed_date,
                department,
                semester
            ):
                print(
                    "📅 Non-working day:",
                    parsed_date
                )

                return []

        except Exception as e:

            print(
                "⚠️ is_working_day check failed:",
                e
            )

        # ============================================================
        # 3. RESOLVE SUBJECT DEPARTMENT
        # ============================================================

        if semester in (
            "1",
            "2",
            "1st",
            "2nd",
            "Semester 1",
            "Semester 2"
        ):

            if department == "Architecture Assistantship":

                subject_department = (
                    "Architecture Assistantship"
                )

            else:

                subject_department = (
                    "Applied Sciences & Humanities"
                )

        else:

            subject_department = department

        # ============================================================
        # 4. GET NORMAL SUBJECTS
        #
        # This query is kept for compatibility/debugging.
        # The actual period-level records are loaded below.
        # ============================================================

        cur.execute(
            """
            SELECT
                t.subject_id,

                COALESCE(
                    NULLIF(TRIM(s.subject_name), ''),
                    t.subject_id
                ) AS subject_name,

                COALESCE(
                    NULLIF(TRIM(t.type), ''),
                    NULLIF(TRIM(s.type), ''),
                    ''
                ) AS subject_type,

                STRING_AGG(
                    DISTINCT TRIM(t.section),
                    ','
                    ORDER BY TRIM(t.section)
                ) AS sections,

                MIN(t.period_no) AS first_period

            FROM timetable_slots t

            INNER JOIN faculty_subject_map fsm
                ON fsm.faculty_id = %s
               AND fsm.subject_id = t.subject_id
               AND fsm.department = %s
               AND fsm.semester = %s

               -- faculty_subject_map uses STATUS
               -- not ACTIVE.
               AND UPPER(
                    TRIM(
                        COALESCE(
                            fsm.status,
                            'ACTIVE'
                        )
                    )
               ) = 'ACTIVE'

            LEFT JOIN subjects s
                ON s.subject_id = t.subject_id

            LEFT JOIN subject_semester_map ssm
                ON ssm.subject_id = t.subject_id
               AND ssm.semester = t.semester

            WHERE
                t.department = %s
                AND t.semester = %s
                AND TRIM(t.day) = %s

            GROUP BY
                t.subject_id,
                s.subject_name,
                t.type,
                s.type

            ORDER BY
                MIN(t.period_no)
            """,
            (
                faculty_id,
                subject_department,
                semester,
                department,
                semester,
                parsed_date.strftime("%a").strip(),
            )
        )

        normal_rows = cur.fetchall()

        print(
            "📚 NORMAL FACULTY SUBJECTS FOUND:",
            len(normal_rows)
        )

        # ============================================================
        # 5. GET NORMAL SUBJECTS AT PERIOD LEVEL
        #
        # IMPORTANT:
        #
        # Leave/substitution is period + section based.
        #
        # Therefore we must NOT use only a subject-level query.
        # ============================================================

        normal_periods = []

        weekday_short = parsed_date.strftime(
            "%a"
        ).strip()

        cur.execute(
            """
            SELECT
                t.subject_id,

                COALESCE(
                    NULLIF(TRIM(s.subject_name), ''),
                    t.subject_id
                ) AS subject_name,

                COALESCE(
                    NULLIF(TRIM(t.type), ''),
                    NULLIF(TRIM(s.type), ''),
                    ''
                ) AS subject_type,

                t.period_no,

                TRIM(
                    COALESCE(
                        t.section,
                        'ALL'
                    )
                ) AS section

            FROM timetable_slots t

            INNER JOIN faculty_subject_map fsm
                ON fsm.faculty_id = %s
               AND fsm.subject_id = t.subject_id
               AND fsm.department = %s
               AND fsm.semester = %s

               -- faculty_subject_map uses STATUS
               -- not ACTIVE.
               AND UPPER(
                    TRIM(
                        COALESCE(
                            fsm.status,
                            'ACTIVE'
                        )
                    )
               ) = 'ACTIVE'

            LEFT JOIN subjects s
                ON s.subject_id = t.subject_id

            WHERE
                t.department = %s
                AND t.semester = %s
                AND TRIM(t.day) = %s

            ORDER BY
                t.period_no
            """,
            (
                faculty_id,
                subject_department,
                semester,
                department,
                semester,
                weekday_short,
            )
        )

        normal_db_rows = cur.fetchall()

        for r in normal_db_rows:

            normal_periods.append({

                "subject_id": str(
                    r[0] or ""
                ).strip(),

                "subject_name": str(
                    r[1] or ""
                ).strip(),

                "type": str(
                    r[2] or ""
                ).strip(),

                "period_no": r[3],

                "section": str(
                    r[4] or "ALL"
                ).strip(),

                # NORMAL
                "is_substitute": False,
            })

        print(
            "📚 NORMAL PERIOD RECORDS:",
            len(normal_periods)
        )

        # ------------------------------------------------------------
        # DEBUG: show the exact NORMAL subjects returned for this date.
        # This makes it immediately clear whether the substitute faculty's
        # own normal subject is present independently of the leave record.
        # ------------------------------------------------------------
        if normal_periods:
            print("📘 NORMAL SUBJECTS FOR THIS DATE:")
            for np_item in normal_periods:
                print(
                    "   →",
                    np_item.get("subject_name", ""),
                    "(",
                    np_item.get("subject_id", ""),
                    ")",
                    "| Period:",
                    np_item.get("period_no"),
                    "| Section:",
                    np_item.get("section"),
                    "| is_substitute=False",
                )
        else:
            print(
                "⚠️ NO NORMAL TIMETABLE PERIOD FOUND FOR FACULTY:",
                faculty_id,
                "| Date:",
                parsed_date,
            )

        # ============================================================
        # 6. GET LEAVE / SUBSTITUTE RECORDS
        #
        # We retrieve records where the logged-in faculty is either:
        #
        #   original_faculty_id
        #
        # OR
        #
        #   substitute_faculty_id
        #
        # for the selected date.
        # ============================================================

        cur.execute(
            """
            SELECT
                department,
                semester,
                class_date,
                period_no,
                section,
                subject_id,
                original_faculty_id,
                substitute_faculty_id,
                substitute_subject_id,
                substitute_faculty_name,
                substitute_subject_name

            FROM faculty_leave_substitute

            WHERE LOWER(TRIM(department))
                    = LOWER(TRIM(%s))

              AND LOWER(TRIM(semester))
                    = LOWER(TRIM(%s))

              AND class_date::date = %s

              AND (
                    LOWER(TRIM(original_faculty_id))
                        = LOWER(TRIM(%s))

                    OR

                    LOWER(TRIM(substitute_faculty_id))
                        = LOWER(TRIM(%s))
              )

            ORDER BY
                period_no
            """,
            (
                department,
                semester,
                parsed_date,
                faculty_id,
                faculty_id,
            )
        )

        leave_rows = cur.fetchall()

        # ============================================================
        # DEBUG
        # ============================================================

        print()
        print("=" * 80)
        print("🔄 LEAVE / SUBSTITUTE DEBUG")
        print("=" * 80)

        print(
            "Department :",
            department
        )

        print(
            "Semester   :",
            semester
        )

        print(
            "Date       :",
            parsed_date
        )

        print(
            "Faculty ID :",
            faculty_id
        )

        print(
            "Records    :",
            len(leave_rows)
        )

        for lr in leave_rows:

            print(
                "   → Period:",
                lr[3],
                "| Section:",
                lr[4],
                "| Subject:",
                lr[5],
                "| Original:",
                lr[6],
                "| Substitute:",
                lr[7],
                "| Sub Subject:",
                lr[8],
            )

        print("=" * 80)

        # ============================================================
        # 7. REMOVE ORIGINAL FACULTY'S LEAVE PERIODS
        #
        # Example:
        #
        # Math faculty:
        #
        #     Mathematics P3
        #
        # Leave:
        #
        #     original_faculty_id = MATH01
        #     period_no = 3
        #
        # Result for Math faculty:
        #
        #     Mathematics P3 is removed.
        #
        # ============================================================

        filtered_normal_periods = []

        for item in normal_periods:

            is_on_leave = False

            item_subject_id = str(
                item["subject_id"] or ""
            ).strip()

            item_section = str(
                item["section"] or "ALL"
            ).strip()

            item_period = item["period_no"]

            for lr in leave_rows:

                original_faculty_id = str(
                    lr[6] or ""
                ).strip()

                # ----------------------------------------------------
                # This leave record belongs to another faculty.
                # ----------------------------------------------------

                if original_faculty_id.lower() != faculty_id.lower():
                    continue

                leave_period = lr[3]

                leave_section = str(
                    lr[4] or "ALL"
                ).strip()

                leave_subject_id = str(
                    lr[5] or ""
                ).strip()

                # ----------------------------------------------------
                # PERIOD MUST MATCH
                # ----------------------------------------------------

                if leave_period != item_period:
                    continue

                # ----------------------------------------------------
                # SUBJECT MUST MATCH
                # ----------------------------------------------------

                if leave_subject_id.lower() != item_subject_id.lower():
                    continue

                # ----------------------------------------------------
                # SECTION
                #
                # ALL means every section.
                # Otherwise exact section match.
                # ----------------------------------------------------

                if (
                    leave_section.upper() != "ALL"
                    and leave_section.upper() != item_section.upper()
                ):
                    continue

                # ----------------------------------------------------
                # THIS NORMAL PERIOD IS ON LEAVE
                # ----------------------------------------------------

                is_on_leave = True

                print(
                    "🚫 REMOVING LEAVE PERIOD:",
                    item["subject_name"],
                    "| Subject:",
                    item_subject_id,
                    "| Period:",
                    item_period,
                    "| Section:",
                    item_section,
                    "| Faculty:",
                    faculty_id,
                )

                break

            # --------------------------------------------------------
            # Keep only periods for which faculty is NOT on leave.
            # --------------------------------------------------------

            if not is_on_leave:

                filtered_normal_periods.append(
                    item
                )

        print(
            "🚫 NORMAL PERIODS AFTER LEAVE FILTER:",
            len(filtered_normal_periods)
        )

        # ============================================================
        # 8. ADD SUBSTITUTE PERIODS
        #
        # CRITICAL RULE:
        #
        # The substitute faculty teaches the ORIGINAL faculty's class.
        #
        # Therefore we ALWAYS use:
        #
        #     lr[5] = original subject_id
        #
        # and NOT:
        #
        #     lr[8] = substitute_subject_id
        #
        # Even if substitute_subject_id exists.
        #
        # Example:
        #
        # Math faculty:
        #
        #     Mathematics P3
        #
        # Physics faculty:
        #
        #     Physics P2 NORMAL
        #
        # Leave/substitute:
        #
        #     Math → P3 → Physics faculty
        #
        # Physics result:
        #
        #     Physics P2 NORMAL
        #     Mathematics P3 SUBSTITUTE
        #
        # Flutter:
        #
        #     Physics (PHY1)
        #     *Mathematics (MATH1)
        #
        # ============================================================

        substitute_periods = []

        for lr in leave_rows:

            original_faculty_id = str(
                lr[6] or ""
            ).strip()

            substitute_faculty_id = str(
                lr[7] or ""
            ).strip()

            # --------------------------------------------------------
            # Only the assigned substitute gets this entry.
            # --------------------------------------------------------

            if substitute_faculty_id.lower() != faculty_id.lower():
                continue

            period_no = lr[3]

            section = str(
                lr[4] or "ALL"
            ).strip()

            # --------------------------------------------------------
            # ORIGINAL SUBJECT
            #
            # This is the subject the substitute is actually teaching.
            # --------------------------------------------------------

            original_subject_id = str(
                lr[5] or ""
            ).strip()

            if not original_subject_id:
                print(
                    "⚠️ SUBSTITUTE RECORD SKIPPED:"
                    " original subject_id is empty"
                )
                continue

            # --------------------------------------------------------
            # DO NOT use substitute_subject_id here.
            #
            # substitute_subject_id is NOT the attendance subject
            # for this adjusted period.
            # --------------------------------------------------------

            display_subject_id = (
                original_subject_id
            )

            # --------------------------------------------------------
            # GET ORIGINAL SUBJECT NAME
            # --------------------------------------------------------

            display_subject_name = ""

            cur.execute(
                """
                SELECT
                    COALESCE(
                        NULLIF(TRIM(subject_name), ''),
                        subject_id
                    )
                FROM subjects
                WHERE subject_id = %s
                LIMIT 1
                """,
                (
                    display_subject_id,
                )
            )

            subject_row = cur.fetchone()

            if subject_row:

                display_subject_name = str(
                    subject_row[0] or ""
                ).strip()

            # --------------------------------------------------------
            # FALLBACK
            # --------------------------------------------------------

            if not display_subject_name:

                display_subject_name = (
                    display_subject_id
                )

            # ========================================================
            # GET ORIGINAL SUBJECT TYPE
            # ========================================================

            subject_type = ""

            cur.execute(
                """
                SELECT
                    COALESCE(
                        NULLIF(TRIM(s.type), ''),
                        NULLIF(TRIM(t.type), ''),
                        ''
                    )
                FROM subjects s

                LEFT JOIN timetable_slots t
                    ON t.subject_id = s.subject_id
                   AND t.department = %s
                   AND t.semester = %s
                   AND t.period_no = %s

                WHERE s.subject_id = %s

                LIMIT 1
                """,
                (
                    department,
                    semester,
                    period_no,
                    display_subject_id,
                )
            )

            type_row = cur.fetchone()

            if type_row:

                subject_type = str(
                    type_row[0] or ""
                ).strip()

            # ========================================================
            # ADD SUBSTITUTE PERIOD
            # ========================================================

            substitute_periods.append({

                "subject_id":
                    display_subject_id,

                "subject_name":
                    display_subject_name,

                "type":
                    subject_type,

                "period_no":
                    period_no,

                "section":
                    section,

                # ⭐ IMPORTANT
                "is_substitute":
                    True,
            })

            print(
                "⭐ SUBSTITUTE PERIOD:",
                display_subject_name,
                "| Subject ID:",
                display_subject_id,
                "| Period:",
                period_no,
                "| Section:",
                section,
                "| Original Faculty:",
                original_faculty_id,
                "| Substitute Faculty:",
                substitute_faculty_id,
                "| is_substitute=True",
            )

        # ============================================================
        # 9. COMBINE NORMAL + SUBSTITUTE
        #
        # A substitute faculty may have:
        #
        #     NORMAL class
        #
        # and
        #
        #     SUBSTITUTE class
        #
        # at different periods.
        #
        # BOTH must remain.
        # ============================================================

        effective_periods = (
            filtered_normal_periods
            +
            substitute_periods
        )

        print(
            "📚 TOTAL EFFECTIVE PERIOD RECORDS:",
            len(effective_periods)
        )

        # ============================================================
        # 10. REMOVE TRUE DUPLICATES
        #
        # IMPORTANT:
        #
        # NORMAL and SUBSTITUTE are NOT duplicates.
        #
        # Therefore is_substitute is part of the key.
        #
        # Example:
        #
        #     PHY1 / P2 / A / False
        #
        # and
        #
        #     PHY1 / P3 / A / True
        #
        # are different records.
        #
        # Even if the period happens to be the same:
        #
        #     PHY1 / P3 / A / False
        #
        #     PHY1 / P3 / A / True
        #
        # they are still separate attendance makers.
        # ============================================================

        unique_periods = {}

        for item in effective_periods:

            subject_id = str(
                item.get("subject_id") or ""
            ).strip()

            period_no = item.get(
                "period_no"
            )

            section = str(
                item.get("section") or "ALL"
            ).strip()

            is_substitute = bool(
                item.get(
                    "is_substitute",
                    False
                )
            )

            # --------------------------------------------------------
            # NORMAL and SUBSTITUTE must have different identities.
            # --------------------------------------------------------

            key = (
                subject_id,
                str(period_no),
                section.upper(),
                is_substitute,
            )

            if key not in unique_periods:

                unique_periods[key] = item

            else:

                print(
                    "⚠️ DUPLICATE EFFECTIVE PERIOD IGNORED:",
                    key
                )

        effective_periods = list(
            unique_periods.values()
        )

        # ============================================================
        # 11. SORT BY PERIOD
        #
        # If same period contains:
        #
        #     NORMAL
        #     SUBSTITUTE
        #
        # NORMAL is shown first.
        # ============================================================

        effective_periods.sort(
            key=lambda x: (
                x["period_no"]
                if x["period_no"] is not None
                else 999999,

                1
                if x.get(
                    "is_substitute",
                    False
                )
                else 0,

                str(
                    x.get(
                        "subject_id",
                        ""
                    )
                )
            )
        )

        # ============================================================
        # 12. BUILD FINAL SUBJECT LIST
        #
        # CRITICAL:
        #
        # Do NOT group only by subject_id.
        #
        # Group by:
        #
        #     subject_id
        #     is_substitute
        #
        # Therefore:
        #
        #     Physics NORMAL
        #
        # and
        #
        #     Physics SUBSTITUTE
        #
        # remain two separate attendance makers.
        # ============================================================

        grouped = {}

        for item in effective_periods:

            subject_id = str(
                item.get(
                    "subject_id",
                    ""
                ) or ""
            ).strip()

            if not subject_id:
                continue

            subject_name = str(
                item.get(
                    "subject_name",
                    ""
                ) or ""
            ).strip()

            subject_type = str(
                item.get(
                    "type",
                    ""
                ) or ""
            ).strip()

            section = str(
                item.get(
                    "section",
                    "ALL"
                ) or "ALL"
            ).strip()

            is_substitute = bool(
                item.get(
                    "is_substitute",
                    False
                )
            )

            # ========================================================
            # IMPORTANT GROUP KEY
            #
            # Same subject:
            #
            #     NORMAL      -> one group
            #     SUBSTITUTE  -> another group
            # ========================================================

            group_key = (
                subject_id,
                is_substitute
            )

            if group_key not in grouped:

                grouped[group_key] = {

                    "subject_id":
                        subject_id,

                    "subject_name":
                        subject_name,

                    "type":
                        subject_type,

                    "sections":
                        [],

                    "is_substitute":
                        is_substitute,

                    "_first_period":
                        item.get(
                            "period_no"
                        ),
                }

            # ========================================================
            # ADD SECTION
            # ========================================================

            if section not in grouped[
                group_key
            ]["sections"]:

                grouped[
                    group_key
                ]["sections"].append(
                    section
                )

            # ========================================================
            # KEEP EARLIEST PERIOD
            # ========================================================

            current_first = grouped[
                group_key
            ].get(
                "_first_period"
            )

            item_period = item.get(
                "period_no"
            )

            if (
                current_first is None
                or (
                    item_period is not None
                    and (
                        current_first is None
                        or item_period < current_first
                    )
                )
            ):

                grouped[
                    group_key
                ]["_first_period"] = (
                    item_period
                )

        # ============================================================
        # 13. SORT FINAL SUBJECTS BY FIRST PERIOD
        # ============================================================

        result = list(
            grouped.values()
        )

        result.sort(
            key=lambda x: (
                x.get(
                    "_first_period"
                )
                if x.get(
                    "_first_period"
                ) is not None
                else 999999,

                1
                if x.get(
                    "is_substitute",
                    False
                )
                else 0,

                str(
                    x.get(
                        "subject_id",
                        ""
                    )
                )
            )
        )

        # ============================================================
        # 14. REMOVE INTERNAL SORT FIELD
        # ============================================================

        for item in result:

            item.pop(
                "_first_period",
                None
            )

        # ============================================================
        # 15. FINAL DEBUG
        # ============================================================

        print()
        print("=" * 80)
        print("📚 EFFECTIVE FACULTY SUBJECTS")
        print("=" * 80)

        print(
            "Faculty:",
            faculty_id
        )

        print(
            "Date:",
            parsed_date
        )

        print(
            "Total:",
            len(result)
        )

        for item in result:

            prefix = (
                "*"
                if item.get(
                    "is_substitute",
                    False
                )
                else ""
            )

            print(
                "   →",
                prefix
                + str(
                    item.get(
                        "subject_name",
                        ""
                    )
                ),
                "("
                + str(
                    item.get(
                        "subject_id",
                        ""
                    )
                )
                + ")",
                "| Type:",
                item.get(
                    "type",
                    ""
                ),
                "| Sections:",
                item.get(
                    "sections",
                    []
                ),
                "| Substitute:",
                item.get(
                    "is_substitute",
                    False
                )
            )

        print("=" * 80)

        # ============================================================
        # 16. RETURN TO FLUTTER
        # ============================================================

        return result

    # ================================================================
    # HTTP EXCEPTION
    # ================================================================

    except HTTPException:
        raise

    # ================================================================
    # GENERAL ERROR
    # ================================================================

    except Exception as e:

        print(
            "❌ get_subjects_by_date error:",
            repr(e)
        )

        raise HTTPException(
            status_code=500,
            detail=(
                "Failed to load subjects: "
                f"{str(e)}"
            )
        )

    # ================================================================
    # ALWAYS CLOSE DATABASE
    # ================================================================

    finally:

        try:
            cur.close()

        except Exception:
            pass

        try:
            conn.close()

        except Exception:
            pass


# ======================================================
# GET WORKSHOP STUDENTS
# ======================================================

@app.get("/workshop/students")
def get_workshop_students(
    department: str,
    semester: str,
    group: str,
    section: str = "all"
):
    """
    Return active students assigned to the selected
    Workshop Group.

    Workshop group display numbering is dynamic.

    Example:

        Group 1 = 17 students
            -> 1 - 17

        Group 2 = 16 students
            -> 18 - 33

        Group 3 = 17 students
            -> 34 - 50

    The next group always starts from:
        previous group's ending number + 1

    IMPORTANT:
        - display_serial is ONLY for display.
        - SBRN remains the permanent student identity.
        - sr_no is NOT modified.
        - Existing /students endpoint is NOT changed.
    """

    # ==================================================
    # NORMALIZE INPUT
    # ==================================================

    department = str(
        department or ""
    ).strip()

    semester = str(
        semester or ""
    ).strip()

    group = str(
        group or ""
    ).strip()

    section = str(
        section or "all"
    ).strip()

    # ==================================================
    # VALIDATE INPUT
    # ==================================================

    if not department:
        raise HTTPException(
            status_code=400,
            detail="Department is required"
        )

    if not semester:
        raise HTTPException(
            status_code=400,
            detail="Semester is required"
        )

    if not group:
        raise HTTPException(
            status_code=400,
            detail="Workshop Group is required"
        )

    # ==================================================
    # DATABASE
    # ==================================================

    conn = connect_db()
    cur = conn.cursor()

    try:

        # ==================================================
        # CHECK student_group COLUMN
        # ==================================================

        cur.execute("""
            SELECT EXISTS (
                SELECT 1
                FROM information_schema.columns
                WHERE table_schema = 'public'
                  AND table_name = 'students'
                  AND column_name = 'student_group'
            )
        """)

        student_group_exists = cur.fetchone()[0]

        if not student_group_exists:

            raise HTTPException(
                status_code=500,
                detail=(
                    "students.student_group column does not "
                    "exist in Cloud database."
                )
            )

        # ==================================================
        # LOAD SELECTED WORKSHOP GROUP
        # ==================================================

        if section.lower() == "all":

            cur.execute("""
                SELECT
                    sbrn,
                    name,
                    department,
                    semester,
                    section,
                    student_group,
                    sr_no
                FROM students
                WHERE
                    LOWER(
                        TRIM(
                            COALESCE(department, '')
                        )
                    )
                    =
                    LOWER(
                        TRIM(%s)
                    )

                    AND

                    LOWER(
                        TRIM(
                            COALESCE(semester, '')
                        )
                    )
                    =
                    LOWER(
                        TRIM(%s)
                    )

                    AND

                    LOWER(
                        TRIM(
                            COALESCE(student_group, '')
                        )
                    )
                    =
                    LOWER(
                        TRIM(%s)
                    )

                    AND

                    COALESCE(
                        status_locked,
                        0
                    ) = 0

                    AND

                    COALESCE(
                        is_deleted,
                        0
                    ) = 0

                    AND

                    UPPER(
                        TRIM(
                            COALESCE(
                                academic_status,
                                'ACTIVE'
                            )
                        )
                    )
                    = 'ACTIVE'

                ORDER BY
                    CASE
                        WHEN sr_no ~ '^[0-9]+$'
                        THEN CAST(sr_no AS INTEGER)
                        ELSE 999999
                    END,
                    name
            """, (
                department,
                semester,
                group
            ))

        else:

            cur.execute("""
                SELECT
                    sbrn,
                    name,
                    department,
                    semester,
                    section,
                    student_group,
                    sr_no
                FROM students
                WHERE
                    LOWER(
                        TRIM(
                            COALESCE(department, '')
                        )
                    )
                    =
                    LOWER(
                        TRIM(%s)
                    )

                    AND

                    LOWER(
                        TRIM(
                            COALESCE(semester, '')
                        )
                    )
                    =
                    LOWER(
                        TRIM(%s)
                    )

                    AND

                    LOWER(
                        TRIM(
                            COALESCE(student_group, '')
                        )
                    )
                    =
                    LOWER(
                        TRIM(%s)
                    )

                    AND

                    LOWER(
                        TRIM(
                            COALESCE(section, '')
                        )
                    )
                    =
                    LOWER(
                        TRIM(%s)
                    )

                    AND

                    COALESCE(
                        status_locked,
                        0
                    ) = 0

                    AND

                    COALESCE(
                        is_deleted,
                        0
                    ) = 0

                    AND

                    UPPER(
                        TRIM(
                            COALESCE(
                                academic_status,
                                'ACTIVE'
                            )
                        )
                    )
                    = 'ACTIVE'

                ORDER BY
                    CASE
                        WHEN sr_no ~ '^[0-9]+$'
                        THEN CAST(sr_no AS INTEGER)
                        ELSE 999999
                    END,
                    name
            """, (
                department,
                semester,
                group,
                section
            ))

        rows = cur.fetchall()

        # ==================================================
        # BUILD SELECTED GROUP STUDENTS
        # ==================================================

        students = []

        for row in rows:

            students.append({
                "sbrn": row[0],
                "name": row[1],
                "department": row[2],
                "semester": row[3],
                "section": row[4],
                "student_group": row[5],
                "sr_no": row[6]
            })

        # ==================================================
        # GET COUNTS OF ALL WORKSHOP GROUPS
        # ==================================================
        #
        # This is the important part.
        #
        # We need to know how many students are in every
        # group before the selected group.
        #
        # Example:
        #
        # Group 1 = 17
        # Group 2 = 16
        # Group 3 = 17
        #
        # Therefore:
        #
        # Group 1 starts at 1
        # Group 2 starts at 18
        # Group 3 starts at 34
        #
        # ==================================================

        cur.execute("""
            SELECT
                TRIM(student_group) AS student_group,
                COUNT(*) AS student_count
            FROM students
            WHERE
                LOWER(
                    TRIM(
                        COALESCE(department, '')
                    )
                )
                =
                LOWER(
                    TRIM(%s)
                )

                AND

                LOWER(
                    TRIM(
                        COALESCE(semester, '')
                    )
                )
                =
                LOWER(
                    TRIM(%s)
                )

                AND

                COALESCE(
                    status_locked,
                    0
                ) = 0

                AND

                COALESCE(
                    is_deleted,
                    0
                ) = 0

                AND

                UPPER(
                    TRIM(
                        COALESCE(
                            academic_status,
                            'ACTIVE'
                        )
                    )
                )
                = 'ACTIVE'

            GROUP BY
                TRIM(student_group)
        """, (
            department,
            semester
        ))

        group_rows = cur.fetchall()

        # ==================================================
        # CREATE NORMALIZED GROUP COUNT MAP
        # ==================================================

        group_counts = {}

        for group_row in group_rows:

            group_name = str(
                group_row[0] or ""
            ).strip()

            student_count = int(
                group_row[1] or 0
            )

            if not group_name:
                continue

            group_counts[
                group_name.lower()
            ] = student_count

        # ==================================================
        # FIND CURRENT GROUP NUMBER
        # ==================================================

        import re

        group_match = re.search(
            r"group\s*(\d+)",
            group.lower()
        )

        if group_match:

            current_group_number = int(
                group_match.group(1)
            )

        else:

            current_group_number = None

        # ==================================================
        # CALCULATE DISPLAY START
        # ==================================================

        display_start = 1

        if current_group_number is not None:

            for previous_group_number in range(
                1,
                current_group_number
            ):

                previous_group_name = (
                    f"group {previous_group_number}"
                )

                previous_count = group_counts.get(
                    previous_group_name.lower(),
                    0
                )

                display_start += previous_count

        # ==================================================
        # ASSIGN DISPLAY SERIAL
        # ==================================================
        #
        # Example:
        #
        # Group 1:
        #     start = 1
        #     17 students
        #     -> 1 ... 17
        #
        # Group 2:
        #     start = 18
        #     16 students
        #     -> 18 ... 33
        #
        # Group 3:
        #     start = 34
        #     17 students
        #     -> 34 ... 50
        #
        # ==================================================

        for index, student in enumerate(
            students
        ):

            student["display_serial"] = (
                display_start + index
            )

        # ==================================================
        # CALCULATE DISPLAY RANGE
        # ==================================================

        if students:

            display_end = (
                display_start
                + len(students)
                - 1
            )

            display_range = (
                f"{display_start}-{display_end}"
            )

        else:

            display_end = display_start - 1
            display_range = "0-0"

        # ==================================================
        # LOG
        # ==================================================

        print()
        print("=" * 70)
        print("🛠 WORKSHOP STUDENTS API")
        print("=" * 70)

        print(
            "Department       :",
            department
        )

        print(
            "Semester         :",
            semester
        )

        print(
            "Group            :",
            group
        )

        print(
            "Section          :",
            section
        )

        print(
            "Students         :",
            len(students)
        )

        print(
            "Display Start    :",
            display_start
        )

        print(
            "Display End      :",
            display_end
        )

        print(
            "Display Range    :",
            display_range
        )

        print(
            "All Group Counts :",
            group_counts
        )

        print("=" * 70)

        # ==================================================
        # RETURN
        # ==================================================

        return {
            "status": "success",

            # Actual Engineering Workshop Practice
            # subject ID is semester-specific.
            "subject_id": (
                "EWP1_P"
                if semester.strip().lower()
                == "1st semester"
                else
                "EWP2_P"
                if semester.strip().lower()
                == "2nd semester"
                else
                "EWP"
            ),

            "subject":
                "Engineering Workshop Practice",

            "department":
                department,

            "semester":
                semester,

            "group":
                group,

            "section":
                section,

            "student_count":
                len(students),

            "display_start":
                display_start,

            "display_end":
                display_end,

            "display_range":
                display_range,

            "students":
                students
        }

    # ==================================================
    # HTTP EXCEPTION
    # ==================================================

    except HTTPException:
        raise

    # ==================================================
    # GENERAL ERROR
    # ==================================================

    except Exception as e:

        print(
            "❌ GET /workshop/students ERROR:",
            repr(e)
        )

        raise HTTPException(
            status_code=500,
            detail=(
                "Failed to load workshop students: "
                f"{str(e)}"
            )
        )

    # ==================================================
    # CLOSE DATABASE
    # ==================================================

    finally:

        release_db(conn)

# ======================================================
# GET STUDENTS (SYNC SAFE VERSION - FINAL FIXED)
# ======================================================


# ======================================================
# ASSIGNMENT MARKS
# THEORY SUBJECTS ONLY
# ======================================================

_ASSIGNMENT_EXAM_TYPES = {
    "1": "Assignment 1",
    "2": "Assignment 2",
    "3": "Assignment 3",
    "4": "Assignment 4",
    "assignment 1": "Assignment 1",
    "assignment 2": "Assignment 2",
    "assignment 3": "Assignment 3",
    "assignment 4": "Assignment 4",
}


def _normalize_assignment_number(value: str) -> str:
    key = str(value or "").strip().lower()
    if key not in _ASSIGNMENT_EXAM_TYPES:
        raise HTTPException(
            status_code=400,
            detail="assignment_number must be Assignment 1, Assignment 2, Assignment 3 or Assignment 4",
        )
    return _ASSIGNMENT_EXAM_TYPES[key]


def _verify_assignment_subject_assignment(
    cur,
    faculty_id: str,
    department: str,
    semester: str,
    subject_id: str,
):
    """
    Assignments are theory-only and have no section selector.

    Faculty subject assignment is resolved from the actual timetable,
    which is already the authoritative workload source in this API.
    The subject must have at least one timetable record for the faculty,
    department and semester, and its effective type must be theory.
    """
    cur.execute(
        """
        SELECT 1
        FROM timetable_slots t
        LEFT JOIN subjects s
          ON LOWER(TRIM(s.subject_id))
           = LOWER(TRIM(t.subject_id))
         AND LOWER(TRIM(COALESCE(s.semester, '')))
           = LOWER(TRIM(t.semester))
         AND LOWER(TRIM(COALESCE(s.department, '')))
           = LOWER(TRIM(%s))
        WHERE LOWER(TRIM(COALESCE(t.faculty_id, '')))
              = LOWER(TRIM(%s))
          AND LOWER(TRIM(COALESCE(t.department, '')))
              = LOWER(TRIM(%s))
          AND LOWER(TRIM(COALESCE(t.semester, '')))
              = LOWER(TRIM(%s))
          AND LOWER(TRIM(COALESCE(t.subject_id, '')))
              = LOWER(TRIM(%s))
          AND UPPER(
                TRIM(
                    COALESCE(
                        NULLIF(TRIM(t.type), ''),
                        NULLIF(TRIM(s.type), ''),
                        'THEORY'
                    )
                )
              ) NOT IN (
                  'LAB',
                  'PRACTICAL',
                  'PRACTICALS',
                  'WORKSHOP'
              )
          AND UPPER(TRIM(COALESCE(t.subject_id, ''))) NOT LIKE '%%_P'
        LIMIT 1
        """,
        (
            department,
            faculty_id,
            department,
            semester,
            subject_id,
        ),
    )

    if cur.fetchone() is None:
        raise HTTPException(
            status_code=403,
            detail="This theory subject is not assigned to the faculty for the selected class.",
        )


@app.get("/assignment-subjects")
def get_assignment_subjects(
    faculty_id: str,
    department: str,
    semester: str,
):
    """
    Return theory subjects assigned to the faculty for Department + Semester.

    There is deliberately NO section parameter. Assignments operate on
    the complete active class.
    """
    faculty_id = str(faculty_id or "").strip()
    department = str(department or "").strip()
    semester = str(semester or "").strip()

    if not faculty_id:
        raise HTTPException(status_code=400, detail="faculty_id is required")
    if not department:
        raise HTTPException(status_code=400, detail="department is required")
    if not semester:
        raise HTTPException(status_code=400, detail="semester is required")

    conn = connect_db()
    cur = conn.cursor()

    try:
        cur.execute(
            """
            SELECT DISTINCT
                TRIM(t.subject_id) AS subject_id,
                COALESCE(
                    NULLIF(TRIM(s.subject_name), ''),
                    TRIM(t.subject_id)
                ) AS subject_name,
                COALESCE(
                    NULLIF(TRIM(t.type), ''),
                    NULLIF(TRIM(s.type), ''),
                    'THEORY'
                ) AS subject_type
            FROM timetable_slots t
            LEFT JOIN subjects s
              ON LOWER(TRIM(s.subject_id))
               = LOWER(TRIM(t.subject_id))
             AND LOWER(TRIM(COALESCE(s.semester, '')))
               = LOWER(TRIM(t.semester))
             AND LOWER(TRIM(COALESCE(s.department, '')))
               = LOWER(TRIM(%s))
            WHERE LOWER(TRIM(COALESCE(t.faculty_id, '')))
                  = LOWER(TRIM(%s))
              AND LOWER(TRIM(COALESCE(t.department, '')))
                  = LOWER(TRIM(%s))
              AND LOWER(TRIM(COALESCE(t.semester, '')))
                  = LOWER(TRIM(%s))
              AND t.subject_id IS NOT NULL
              AND TRIM(t.subject_id) <> ''
              AND UPPER(
                    TRIM(
                        COALESCE(
                            NULLIF(TRIM(t.type), ''),
                            NULLIF(TRIM(s.type), ''),
                            'THEORY'
                        )
                    )
                  ) NOT IN (
                      'LAB',
                      'PRACTICAL',
                      'PRACTICALS',
                      'WORKSHOP'
                  )
              AND UPPER(TRIM(t.subject_id)) NOT LIKE '%%_P'
            ORDER BY
                COALESCE(
                    NULLIF(TRIM(s.subject_name), ''),
                    TRIM(t.subject_id)
                ),
                TRIM(t.subject_id)
            """,
            (
                department,
                faculty_id,
                department,
                semester,
            ),
        )

        subjects = []
        seen = set()

        for row in cur.fetchall():
            subject_id = str(row[0] or "").strip()
            if not subject_id:
                continue

            key = subject_id.lower()
            if key in seen:
                continue

            seen.add(key)
            subjects.append(
                {
                    "subject_id": subject_id,
                    "subject_name": str(row[1] or subject_id).strip(),
                    "type": str(row[2] or "THEORY").strip(),
                }
            )

        print(
            "📚 ASSIGNMENT THEORY SUBJECTS → "
            f"Faculty={faculty_id} | "
            f"Department={department} | "
            f"Semester={semester} | "
            f"Subjects={len(subjects)}"
        )

        return {
            "status": "success",
            "faculty_id": faculty_id,
            "department": department,
            "semester": semester,
            "subjects": subjects,
        }

    except HTTPException:
        raise

    except Exception as e:
        print("❌ ASSIGNMENT SUBJECTS ERROR:", e)
        raise HTTPException(
            status_code=500,
            detail=f"Failed to load assignment subjects: {str(e)}",
        )

    finally:
        release_db(conn)


@app.get("/assignment-marks")
def get_assignment_marks(
    faculty_id: str,
    department: str,
    semester: str,
    subject_id: str,
    assignment_number: str,
):
    """
    Load saved Assignment marks.

    Logical identity remains the existing exam_marks identity:
        sbrn + semester + exam_type + subject_id

    No section is part of Assignment identity.
    """
    faculty_id = str(faculty_id or "").strip()
    department = str(department or "").strip()
    semester = str(semester or "").strip()
    subject_id = str(subject_id or "").strip()
    exam_type = _normalize_assignment_number(assignment_number)

    if not faculty_id:
        raise HTTPException(status_code=400, detail="faculty_id is required")
    if not department:
        raise HTTPException(status_code=400, detail="department is required")
    if not semester:
        raise HTTPException(status_code=400, detail="semester is required")
    if not subject_id:
        raise HTTPException(status_code=400, detail="subject_id is required")

    conn = connect_db()
    cur = conn.cursor()

    try:
        _verify_assignment_subject_assignment(
            cur,
            faculty_id,
            department,
            semester,
            subject_id,
        )

        cur.execute(
            """
            SELECT
                em.sbrn,
                em.marks,
                em.max_marks,
                em.exam_date,
                em.version
            FROM exam_marks em
            INNER JOIN students st
              ON LOWER(TRIM(st.sbrn))
               = LOWER(TRIM(em.sbrn))
            WHERE LOWER(TRIM(em.semester))
                    = LOWER(TRIM(%s))
              AND LOWER(TRIM(em.exam_type))
                    = LOWER(TRIM(%s))
              AND LOWER(TRIM(COALESCE(em.subject_id, '')))
                    = LOWER(TRIM(%s))
              AND LOWER(TRIM(COALESCE(st.department, '')))
                    = LOWER(TRIM(%s))
              AND LOWER(TRIM(COALESCE(st.semester, '')))
                    = LOWER(TRIM(%s))
              AND COALESCE(st.status_locked, 0) = 0
              AND UPPER(
                    TRIM(
                        COALESCE(st.academic_status, 'ACTIVE')
                    )
                  ) = 'ACTIVE'
            ORDER BY
                st.sr_no ASC,
                st.sbrn ASC,
                em.id DESC
            """,
            (
                semester,
                exam_type,
                subject_id,
                department,
                semester,
            ),
        )

        rows = []
        seen = set()
        max_marks = None

        for row in cur.fetchall():
            sbrn = str(row[0] or "").strip()
            if not sbrn or sbrn.lower() in seen:
                continue

            seen.add(sbrn.lower())

            if row[2] is not None and max_marks is None:
                try:
                    max_marks = int(row[2])
                except (TypeError, ValueError):
                    max_marks = None

            rows.append(
                {
                    "sbrn": sbrn,
                    "marks": row[1],
                    "max_marks": row[2],
                    "exam_date": (
                        row[3].isoformat()
                        if hasattr(row[3], "isoformat")
                        else row[3]
                    ),
                    "version": row[4],
                }
            )

        return {
            "status": "success",
            "faculty_id": faculty_id,
            "department": department,
            "semester": semester,
            "subject_id": subject_id,
            "assignment_number": exam_type,
            "max_marks": max_marks,
            "students": rows,
        }

    except HTTPException:
        raise

    except Exception as e:
        print("❌ ASSIGNMENT MARKS GET ERROR:", e)
        raise HTTPException(
            status_code=500,
            detail=f"Failed to load assignment marks: {str(e)}",
        )

    finally:
        release_db(conn)


@app.post("/assignment-marks")
def save_assignment_marks(payload: dict = Body(...)):
    """
    Save Assignment marks for the complete active class.

    Blank/null marks clear the saved value.
    There is intentionally NO section field.
    """
    if not isinstance(payload, dict):
        raise HTTPException(status_code=400, detail="Invalid payload")

    faculty_id = str(payload.get("faculty_id") or "").strip()
    department = str(payload.get("department") or "").strip()
    semester = str(payload.get("semester") or "").strip()
    subject_id = str(payload.get("subject_id") or "").strip()
    exam_type = _normalize_assignment_number(payload.get("assignment_number"))

    if not faculty_id:
        raise HTTPException(status_code=400, detail="faculty_id is required")
    if not department:
        raise HTTPException(status_code=400, detail="department is required")
    if not semester:
        raise HTTPException(status_code=400, detail="semester is required")
    if not subject_id:
        raise HTTPException(status_code=400, detail="subject_id is required")

    raw_max_marks = payload.get("max_marks", 20)

    try:
        max_marks_float = float(raw_max_marks)
        if not max_marks_float.is_integer():
            raise ValueError
        max_marks = int(max_marks_float)
    except (TypeError, ValueError):
        raise HTTPException(
            status_code=400,
            detail="max_marks must be a whole number",
        )

    if max_marks <= 0:
        raise HTTPException(
            status_code=400,
            detail="max_marks must be greater than zero",
        )

    students_payload = payload.get("students")

    if not isinstance(students_payload, list):
        raise HTTPException(
            status_code=400,
            detail="students must be a list",
        )

    conn = connect_db()
    cur = conn.cursor()

    try:
        _verify_assignment_subject_assignment(
            cur,
            faculty_id,
            department,
            semester,
            subject_id,
        )

        # ----------------------------------------------------------
        # Active students are authoritative on the server.
        # This prevents saving marks against another department,
        # semester, locked student or inactive student.
        # ----------------------------------------------------------
        cur.execute(
            """
            SELECT
                sbrn
            FROM students
            WHERE LOWER(TRIM(COALESCE(department, '')))
                    = LOWER(TRIM(%s))
              AND LOWER(TRIM(COALESCE(semester, '')))
                    = LOWER(TRIM(%s))
              AND COALESCE(status_locked, 0) = 0
              AND UPPER(
                    TRIM(
                        COALESCE(academic_status, 'ACTIVE')
                    )
                  ) = 'ACTIVE'
            """,
            (department, semester),
        )

        active_sbrns = {
            str(row[0] or "").strip().lower()
            for row in cur.fetchall()
            if str(row[0] or "").strip()
        }

        now = datetime.now()
        saved = 0
        cleared = 0

        for index, item in enumerate(students_payload, start=1):
            if not isinstance(item, dict):
                raise HTTPException(
                    status_code=400,
                    detail=f"Invalid student row {index}",
                )

            sbrn = str(item.get("sbrn") or "").strip()

            if not sbrn:
                continue

            if sbrn.lower() not in active_sbrns:
                raise HTTPException(
                    status_code=400,
                    detail=(
                        f"Student {sbrn} is not an active student "
                        "of the selected department and semester."
                    ),
                )

            marks = item.get("marks")

            # Blank/null means CLEAR the saved mark.
            if marks is None or (
                isinstance(marks, str) and not marks.strip()
            ):
                numeric_marks = None
            else:
                try:
                    numeric_value = float(marks)

                    if not numeric_value.is_integer():
                        raise HTTPException(
                            status_code=400,
                            detail=f"Marks must be a whole number for {sbrn}.",
                        )

                    numeric_marks = int(numeric_value)

                except HTTPException:
                    raise

                except (TypeError, ValueError):
                    raise HTTPException(
                        status_code=400,
                        detail=f"Invalid marks for {sbrn}.",
                    )

                if numeric_marks < 0 or numeric_marks > max_marks:
                    raise HTTPException(
                        status_code=400,
                        detail=(
                            f"Marks for {sbrn} must be between "
                            f"0 and {max_marks}."
                        ),
                    )

            # Existing exam_marks logical identity:
            # sbrn + semester + exam_type + subject_id
            cur.execute(
                """
                SELECT id, version
                FROM exam_marks
                WHERE LOWER(TRIM(sbrn))
                        = LOWER(TRIM(%s))
                  AND LOWER(TRIM(semester))
                        = LOWER(TRIM(%s))
                  AND LOWER(TRIM(exam_type))
                        = LOWER(TRIM(%s))
                  AND LOWER(TRIM(COALESCE(subject_id, '')))
                        = LOWER(TRIM(%s))
                ORDER BY id DESC
                LIMIT 1
                """,
                (
                    sbrn,
                    semester,
                    exam_type,
                    subject_id,
                ),
            )

            existing = cur.fetchone()

            # PostgreSQL exam_marks.marks is NOT NULL. Therefore a blank
            # Assignment field must NEVER be inserted/updated as NULL.
            #
            # Behaviour:
            #   • blank + existing row  -> DELETE the saved mark
            #   • blank + no existing row -> do nothing
            #   • numeric mark -> UPDATE existing row or INSERT new row
            #
            # This also allows the faculty to save the whole class even when
            # some students have not yet received a mark.
            if numeric_marks is None:
                if existing is not None:
                    cur.execute(
                        """
                        DELETE FROM exam_marks
                        WHERE id = %s
                        """,
                        (existing[0],),
                    )
                continue

            if existing is not None:
                cur.execute(
                    """
                    UPDATE exam_marks
                    SET
                        marks = %s,
                        max_marks = %s,
                        last_updated = %s,
                        version = COALESCE(version, 0) + 1,
                        sync_pending = 0
                    WHERE id = %s
                    """,
                    (
                        numeric_marks,
                        max_marks,
                        now,
                        existing[0],
                    ),
                )

            else:
                # Keep the same cloud-side ID strategy already used by
                # the existing Practical Marks / exam_marks code.
                cur.execute(
                    "SELECT pg_advisory_xact_lock(7465321)"
                )

                cur.execute(
                    """
                    SELECT COALESCE(MAX(id), 0) + 1
                    FROM exam_marks
                    """
                )

                next_id_row = cur.fetchone()
                next_id = (
                    int(next_id_row[0])
                    if next_id_row and next_id_row[0] is not None
                    else 1
                )

                cur.execute(
                    """
                    INSERT INTO exam_marks
                    (
                        id,
                        sbrn,
                        semester,
                        exam_type,
                        subject_id,
                        marks,
                        max_marks,
                        exam_date,
                        last_updated,
                        version,
                        sync_pending
                    )
                    VALUES
                    (
                        %s,
                        %s,
                        %s,
                        %s,
                        %s,
                        %s,
                        %s,
                        NULL,
                        %s,
                        1,
                        0
                    )
                    """,
                    (
                        next_id,
                        sbrn,
                        semester,
                        exam_type,
                        subject_id,
                        numeric_marks,
                        max_marks,
                        now,
                    ),
                )

                try:
                    cur.execute(
                        """
                        SELECT pg_get_serial_sequence(
                            'exam_marks',
                            'id'
                        )
                        """
                    )
                    sequence_row = cur.fetchone()

                    if sequence_row and sequence_row[0]:
                        cur.execute(
                            "SELECT setval(%s, %s, true)",
                            (
                                sequence_row[0],
                                next_id,
                            ),
                        )
                except Exception as sequence_error:
                    # The explicit ID is already valid. Do not make a
                    # successful Assignment save fail only because a legacy
                    # deployment has no serial sequence.
                    print(
                        "⚠️ ASSIGNMENT sequence sync skipped:",
                        sequence_error,
                    )

            if numeric_marks is None:
                cleared += 1
            else:
                saved += 1

        conn.commit()

        try:
            # Keep the same realtime mechanism used by exam_marks.
            import asyncio

            try:
                loop = asyncio.get_running_loop()
                loop.create_task(broadcast_event("exam_marks"))
            except RuntimeError:
                pass
        except Exception as broadcast_error:
            print(
                "⚠️ ASSIGNMENT broadcast skipped:",
                broadcast_error,
            )

        print(
            "💾 ASSIGNMENT MARKS SAVED → "
            f"Faculty={faculty_id} | "
            f"Department={department} | "
            f"Semester={semester} | "
            f"Subject={subject_id} | "
            f"Exam={exam_type} | "
            f"Max={max_marks} | "
            f"Saved={saved} | "
            f"Cleared={cleared}"
        )

        return {
            "status": "success",
            "message": "Assignment marks saved successfully",
            "faculty_id": faculty_id,
            "department": department,
            "semester": semester,
            "subject_id": subject_id,
            "assignment_number": exam_type,
            "max_marks": max_marks,
            "saved": saved,
            "cleared": cleared,
        }

    except HTTPException:
        conn.rollback()
        raise

    except Exception as e:
        conn.rollback()
        print("❌ ASSIGNMENT MARKS SAVE ERROR:", e)
        raise HTTPException(
            status_code=500,
            detail=f"Failed to save assignment marks: {str(e)}",
        )

    finally:
        release_db(conn)





# ======================================================
# CLASS TESTS
# THEORY SUBJECTS ONLY
# ======================================================

_CLASS_TEST_EXAM_TYPES = {
    "1": "Class Test 1",
    "2": "Class Test 2",
    "3": "Class Test 3",
    "class test 1": "Class Test 1",
    "class test 2": "Class Test 2",
    "class test 3": "Class Test 3",
}


def _normalize_class_test_number(value: str) -> str:
    key = str(value or "").strip().lower()
    if key not in _CLASS_TEST_EXAM_TYPES:
        raise HTTPException(
            status_code=400,
            detail="test_number must be Class Test 1, Class Test 2 or Class Test 3",
        )
    return _CLASS_TEST_EXAM_TYPES[key]


def _verify_class_test_subject_assignment(
    cur,
    faculty_id: str,
    department: str,
    semester: str,
    subject_id: str,
):
    """
    Class Tests are theory-only and have no section selector.

    Faculty subject assignment is resolved from the actual timetable,
    which is already the authoritative workload source in this API.
    The subject must have at least one timetable record for the faculty,
    department and semester, and its effective type must be theory.
    """
    cur.execute(
        """
        SELECT 1
        FROM timetable_slots t
        LEFT JOIN subjects s
          ON LOWER(TRIM(s.subject_id))
           = LOWER(TRIM(t.subject_id))
         AND LOWER(TRIM(COALESCE(s.semester, '')))
           = LOWER(TRIM(t.semester))
         AND LOWER(TRIM(COALESCE(s.department, '')))
           = LOWER(TRIM(%s))
        WHERE LOWER(TRIM(COALESCE(t.faculty_id, '')))
              = LOWER(TRIM(%s))
          AND LOWER(TRIM(COALESCE(t.department, '')))
              = LOWER(TRIM(%s))
          AND LOWER(TRIM(COALESCE(t.semester, '')))
              = LOWER(TRIM(%s))
          AND LOWER(TRIM(COALESCE(t.subject_id, '')))
              = LOWER(TRIM(%s))
          AND UPPER(
                TRIM(
                    COALESCE(
                        NULLIF(TRIM(t.type), ''),
                        NULLIF(TRIM(s.type), ''),
                        'THEORY'
                    )
                )
              ) NOT IN (
                  'LAB',
                  'PRACTICAL',
                  'PRACTICALS',
                  'WORKSHOP'
              )
          AND UPPER(TRIM(COALESCE(t.subject_id, ''))) NOT LIKE '%%_P'
        LIMIT 1
        """,
        (
            department,
            faculty_id,
            department,
            semester,
            subject_id,
        ),
    )

    if cur.fetchone() is None:
        raise HTTPException(
            status_code=403,
            detail="This theory subject is not assigned to the faculty for the selected class.",
        )


@app.get("/class-test-subjects")
def get_class_test_subjects(
    faculty_id: str,
    department: str,
    semester: str,
):
    """
    Return theory subjects assigned to the faculty for Department + Semester.

    There is deliberately NO section parameter. Class Tests operate on
    the complete active class.
    """
    faculty_id = str(faculty_id or "").strip()
    department = str(department or "").strip()
    semester = str(semester or "").strip()

    if not faculty_id:
        raise HTTPException(status_code=400, detail="faculty_id is required")
    if not department:
        raise HTTPException(status_code=400, detail="department is required")
    if not semester:
        raise HTTPException(status_code=400, detail="semester is required")

    conn = connect_db()
    cur = conn.cursor()

    try:
        cur.execute(
            """
            SELECT DISTINCT
                TRIM(t.subject_id) AS subject_id,
                COALESCE(
                    NULLIF(TRIM(s.subject_name), ''),
                    TRIM(t.subject_id)
                ) AS subject_name,
                COALESCE(
                    NULLIF(TRIM(t.type), ''),
                    NULLIF(TRIM(s.type), ''),
                    'THEORY'
                ) AS subject_type
            FROM timetable_slots t
            LEFT JOIN subjects s
              ON LOWER(TRIM(s.subject_id))
               = LOWER(TRIM(t.subject_id))
             AND LOWER(TRIM(COALESCE(s.semester, '')))
               = LOWER(TRIM(t.semester))
             AND LOWER(TRIM(COALESCE(s.department, '')))
               = LOWER(TRIM(%s))
            WHERE LOWER(TRIM(COALESCE(t.faculty_id, '')))
                  = LOWER(TRIM(%s))
              AND LOWER(TRIM(COALESCE(t.department, '')))
                  = LOWER(TRIM(%s))
              AND LOWER(TRIM(COALESCE(t.semester, '')))
                  = LOWER(TRIM(%s))
              AND t.subject_id IS NOT NULL
              AND TRIM(t.subject_id) <> ''
              AND UPPER(
                    TRIM(
                        COALESCE(
                            NULLIF(TRIM(t.type), ''),
                            NULLIF(TRIM(s.type), ''),
                            'THEORY'
                        )
                    )
                  ) NOT IN (
                      'LAB',
                      'PRACTICAL',
                      'PRACTICALS',
                      'WORKSHOP'
                  )
              AND UPPER(TRIM(t.subject_id)) NOT LIKE '%%_P'
            ORDER BY
                COALESCE(
                    NULLIF(TRIM(s.subject_name), ''),
                    TRIM(t.subject_id)
                ),
                TRIM(t.subject_id)
            """,
            (
                department,
                faculty_id,
                department,
                semester,
            ),
        )

        subjects = []
        seen = set()

        for row in cur.fetchall():
            subject_id = str(row[0] or "").strip()
            if not subject_id:
                continue

            key = subject_id.lower()
            if key in seen:
                continue

            seen.add(key)
            subjects.append(
                {
                    "subject_id": subject_id,
                    "subject_name": str(row[1] or subject_id).strip(),
                    "type": str(row[2] or "THEORY").strip(),
                }
            )

        print(
            "📚 CLASS TEST THEORY SUBJECTS → "
            f"Faculty={faculty_id} | "
            f"Department={department} | "
            f"Semester={semester} | "
            f"Subjects={len(subjects)}"
        )

        return {
            "status": "success",
            "faculty_id": faculty_id,
            "department": department,
            "semester": semester,
            "subjects": subjects,
        }

    except HTTPException:
        raise

    except Exception as e:
        print("❌ CLASS TEST SUBJECTS ERROR:", e)
        raise HTTPException(
            status_code=500,
            detail=f"Failed to load class test subjects: {str(e)}",
        )

    finally:
        release_db(conn)


@app.get("/class-test-marks")
def get_class_test_marks(
    faculty_id: str,
    department: str,
    semester: str,
    subject_id: str,
    test_number: str,
):
    """
    Load saved Class Test marks.

    Logical identity remains the existing exam_marks identity:
        sbrn + semester + exam_type + subject_id

    No section is part of Class Test identity.
    """
    faculty_id = str(faculty_id or "").strip()
    department = str(department or "").strip()
    semester = str(semester or "").strip()
    subject_id = str(subject_id or "").strip()
    exam_type = _normalize_class_test_number(test_number)

    if not faculty_id:
        raise HTTPException(status_code=400, detail="faculty_id is required")
    if not department:
        raise HTTPException(status_code=400, detail="department is required")
    if not semester:
        raise HTTPException(status_code=400, detail="semester is required")
    if not subject_id:
        raise HTTPException(status_code=400, detail="subject_id is required")

    conn = connect_db()
    cur = conn.cursor()

    try:
        _verify_class_test_subject_assignment(
            cur,
            faculty_id,
            department,
            semester,
            subject_id,
        )

        cur.execute(
            """
            SELECT
                em.sbrn,
                em.marks,
                em.max_marks,
                em.exam_date,
                em.version
            FROM exam_marks em
            INNER JOIN students st
              ON LOWER(TRIM(st.sbrn))
               = LOWER(TRIM(em.sbrn))
            WHERE LOWER(TRIM(em.semester))
                    = LOWER(TRIM(%s))
              AND LOWER(TRIM(em.exam_type))
                    = LOWER(TRIM(%s))
              AND LOWER(TRIM(COALESCE(em.subject_id, '')))
                    = LOWER(TRIM(%s))
              AND LOWER(TRIM(COALESCE(st.department, '')))
                    = LOWER(TRIM(%s))
              AND LOWER(TRIM(COALESCE(st.semester, '')))
                    = LOWER(TRIM(%s))
              AND COALESCE(st.status_locked, 0) = 0
              AND UPPER(
                    TRIM(
                        COALESCE(st.academic_status, 'ACTIVE')
                    )
                  ) = 'ACTIVE'
            ORDER BY
                st.sr_no ASC,
                st.sbrn ASC,
                em.id DESC
            """,
            (
                semester,
                exam_type,
                subject_id,
                department,
                semester,
            ),
        )

        rows = []
        seen = set()
        max_marks = None

        for row in cur.fetchall():
            sbrn = str(row[0] or "").strip()
            if not sbrn or sbrn.lower() in seen:
                continue

            seen.add(sbrn.lower())

            if row[2] is not None and max_marks is None:
                try:
                    max_marks = int(row[2])
                except (TypeError, ValueError):
                    max_marks = None

            rows.append(
                {
                    "sbrn": sbrn,
                    "marks": row[1],
                    "max_marks": row[2],
                    "exam_date": (
                        row[3].isoformat()
                        if hasattr(row[3], "isoformat")
                        else row[3]
                    ),
                    "version": row[4],
                }
            )

        return {
            "status": "success",
            "faculty_id": faculty_id,
            "department": department,
            "semester": semester,
            "subject_id": subject_id,
            "test_number": exam_type,
            "max_marks": max_marks,
            "students": rows,
        }

    except HTTPException:
        raise

    except Exception as e:
        print("❌ CLASS TEST MARKS GET ERROR:", e)
        raise HTTPException(
            status_code=500,
            detail=f"Failed to load class test marks: {str(e)}",
        )

    finally:
        release_db(conn)


@app.post("/class-test-marks")
def save_class_test_marks(payload: dict = Body(...)):
    """
    Save Class Test marks for the complete active class.

    Blank/null marks clear the saved value.
    There is intentionally NO section field.
    """
    if not isinstance(payload, dict):
        raise HTTPException(status_code=400, detail="Invalid payload")

    faculty_id = str(payload.get("faculty_id") or "").strip()
    department = str(payload.get("department") or "").strip()
    semester = str(payload.get("semester") or "").strip()
    subject_id = str(payload.get("subject_id") or "").strip()
    exam_type = _normalize_class_test_number(payload.get("test_number"))

    if not faculty_id:
        raise HTTPException(status_code=400, detail="faculty_id is required")
    if not department:
        raise HTTPException(status_code=400, detail="department is required")
    if not semester:
        raise HTTPException(status_code=400, detail="semester is required")
    if not subject_id:
        raise HTTPException(status_code=400, detail="subject_id is required")

    raw_max_marks = payload.get("max_marks", 20)

    try:
        max_marks_float = float(raw_max_marks)
        if not max_marks_float.is_integer():
            raise ValueError
        max_marks = int(max_marks_float)
    except (TypeError, ValueError):
        raise HTTPException(
            status_code=400,
            detail="max_marks must be a whole number",
        )

    if max_marks <= 0:
        raise HTTPException(
            status_code=400,
            detail="max_marks must be greater than zero",
        )

    students_payload = payload.get("students")

    if not isinstance(students_payload, list):
        raise HTTPException(
            status_code=400,
            detail="students must be a list",
        )

    conn = connect_db()
    cur = conn.cursor()

    try:
        _verify_class_test_subject_assignment(
            cur,
            faculty_id,
            department,
            semester,
            subject_id,
        )

        # ----------------------------------------------------------
        # Active students are authoritative on the server.
        # This prevents saving marks against another department,
        # semester, locked student or inactive student.
        # ----------------------------------------------------------
        cur.execute(
            """
            SELECT
                sbrn
            FROM students
            WHERE LOWER(TRIM(COALESCE(department, '')))
                    = LOWER(TRIM(%s))
              AND LOWER(TRIM(COALESCE(semester, '')))
                    = LOWER(TRIM(%s))
              AND COALESCE(status_locked, 0) = 0
              AND UPPER(
                    TRIM(
                        COALESCE(academic_status, 'ACTIVE')
                    )
                  ) = 'ACTIVE'
            """,
            (department, semester),
        )

        active_sbrns = {
            str(row[0] or "").strip().lower()
            for row in cur.fetchall()
            if str(row[0] or "").strip()
        }

        now = datetime.now()
        saved = 0
        cleared = 0

        for index, item in enumerate(students_payload, start=1):
            if not isinstance(item, dict):
                raise HTTPException(
                    status_code=400,
                    detail=f"Invalid student row {index}",
                )

            sbrn = str(item.get("sbrn") or "").strip()

            if not sbrn:
                continue

            if sbrn.lower() not in active_sbrns:
                raise HTTPException(
                    status_code=400,
                    detail=(
                        f"Student {sbrn} is not an active student "
                        "of the selected department and semester."
                    ),
                )

            marks = item.get("marks")

            # Blank/null means CLEAR the saved mark.
            if marks is None or (
                isinstance(marks, str) and not marks.strip()
            ):
                numeric_marks = None
            else:
                try:
                    numeric_value = float(marks)

                    if not numeric_value.is_integer():
                        raise HTTPException(
                            status_code=400,
                            detail=f"Marks must be a whole number for {sbrn}.",
                        )

                    numeric_marks = int(numeric_value)

                except HTTPException:
                    raise

                except (TypeError, ValueError):
                    raise HTTPException(
                        status_code=400,
                        detail=f"Invalid marks for {sbrn}.",
                    )

                if numeric_marks < 0 or numeric_marks > max_marks:
                    raise HTTPException(
                        status_code=400,
                        detail=(
                            f"Marks for {sbrn} must be between "
                            f"0 and {max_marks}."
                        ),
                    )

            # Existing exam_marks logical identity:
            # sbrn + semester + exam_type + subject_id
            cur.execute(
                """
                SELECT id, version
                FROM exam_marks
                WHERE LOWER(TRIM(sbrn))
                        = LOWER(TRIM(%s))
                  AND LOWER(TRIM(semester))
                        = LOWER(TRIM(%s))
                  AND LOWER(TRIM(exam_type))
                        = LOWER(TRIM(%s))
                  AND LOWER(TRIM(COALESCE(subject_id, '')))
                        = LOWER(TRIM(%s))
                ORDER BY id DESC
                LIMIT 1
                """,
                (
                    sbrn,
                    semester,
                    exam_type,
                    subject_id,
                ),
            )

            existing = cur.fetchone()

            # PostgreSQL exam_marks.marks is NOT NULL. Therefore a blank
            # Class Test field must NEVER be inserted/updated as NULL.
            #
            # Behaviour:
            #   • blank + existing row  -> DELETE the saved mark
            #   • blank + no existing row -> do nothing
            #   • numeric mark -> UPDATE existing row or INSERT new row
            #
            # This also allows the faculty to save the whole class even when
            # some students have not yet received a mark.
            if numeric_marks is None:
                if existing is not None:
                    cur.execute(
                        """
                        DELETE FROM exam_marks
                        WHERE id = %s
                        """,
                        (existing[0],),
                    )
                continue

            if existing is not None:
                cur.execute(
                    """
                    UPDATE exam_marks
                    SET
                        marks = %s,
                        max_marks = %s,
                        last_updated = %s,
                        version = COALESCE(version, 0) + 1,
                        sync_pending = 0
                    WHERE id = %s
                    """,
                    (
                        numeric_marks,
                        max_marks,
                        now,
                        existing[0],
                    ),
                )

            else:
                # Keep the same cloud-side ID strategy already used by
                # the existing Practical Marks / exam_marks code.
                cur.execute(
                    "SELECT pg_advisory_xact_lock(7465321)"
                )

                cur.execute(
                    """
                    SELECT COALESCE(MAX(id), 0) + 1
                    FROM exam_marks
                    """
                )

                next_id_row = cur.fetchone()
                next_id = (
                    int(next_id_row[0])
                    if next_id_row and next_id_row[0] is not None
                    else 1
                )

                cur.execute(
                    """
                    INSERT INTO exam_marks
                    (
                        id,
                        sbrn,
                        semester,
                        exam_type,
                        subject_id,
                        marks,
                        max_marks,
                        exam_date,
                        last_updated,
                        version,
                        sync_pending
                    )
                    VALUES
                    (
                        %s,
                        %s,
                        %s,
                        %s,
                        %s,
                        %s,
                        %s,
                        NULL,
                        %s,
                        1,
                        0
                    )
                    """,
                    (
                        next_id,
                        sbrn,
                        semester,
                        exam_type,
                        subject_id,
                        numeric_marks,
                        max_marks,
                        now,
                    ),
                )

                try:
                    cur.execute(
                        """
                        SELECT pg_get_serial_sequence(
                            'exam_marks',
                            'id'
                        )
                        """
                    )
                    sequence_row = cur.fetchone()

                    if sequence_row and sequence_row[0]:
                        cur.execute(
                            "SELECT setval(%s, %s, true)",
                            (
                                sequence_row[0],
                                next_id,
                            ),
                        )
                except Exception as sequence_error:
                    # The explicit ID is already valid. Do not make a
                    # successful Class Test save fail only because a legacy
                    # deployment has no serial sequence.
                    print(
                        "⚠️ CLASS TEST sequence sync skipped:",
                        sequence_error,
                    )

            if numeric_marks is None:
                cleared += 1
            else:
                saved += 1

        conn.commit()

        try:
            # Keep the same realtime mechanism used by exam_marks.
            import asyncio

            try:
                loop = asyncio.get_running_loop()
                loop.create_task(broadcast_event("exam_marks"))
            except RuntimeError:
                pass
        except Exception as broadcast_error:
            print(
                "⚠️ CLASS TEST broadcast skipped:",
                broadcast_error,
            )

        print(
            "💾 CLASS TEST MARKS SAVED → "
            f"Faculty={faculty_id} | "
            f"Department={department} | "
            f"Semester={semester} | "
            f"Subject={subject_id} | "
            f"Exam={exam_type} | "
            f"Max={max_marks} | "
            f"Saved={saved} | "
            f"Cleared={cleared}"
        )

        return {
            "status": "success",
            "message": "Class Test marks saved successfully",
            "faculty_id": faculty_id,
            "department": department,
            "semester": semester,
            "subject_id": subject_id,
            "test_number": exam_type,
            "max_marks": max_marks,
            "saved": saved,
            "cleared": cleared,
        }

    except HTTPException:
        conn.rollback()
        raise

    except Exception as e:
        conn.rollback()
        print("❌ CLASS TEST MARKS SAVE ERROR:", e)
        raise HTTPException(
            status_code=500,
            detail=f"Failed to save class test marks: {str(e)}",
        )

    finally:
        release_db(conn)




# ======================================================
# HOUSE TESTS
# THEORY SUBJECTS ONLY
# ======================================================
#
# House Test follows the same rules as Class Tests:
#   * theory subjects only
#   * faculty assignment from timetable_slots
#   * no section filter
#   * all active students in department + semester
#   * exam_marks logical identity:
#       sbrn + semester + exam_type + subject_id
#
# The saved exam_type is always exactly "House Test".
# ======================================================

@app.get("/house-test-subjects")
def get_house_test_subjects(
    faculty_id: str,
    department: str,
    semester: str,
):
    faculty_id = str(faculty_id or "").strip()
    department = str(department or "").strip()
    semester = str(semester or "").strip()

    if not faculty_id:
        raise HTTPException(status_code=400, detail="faculty_id is required")
    if not department:
        raise HTTPException(status_code=400, detail="department is required")
    if not semester:
        raise HTTPException(status_code=400, detail="semester is required")

    conn = connect_db()
    cur = conn.cursor()

    try:
        cur.execute("""
            SELECT DISTINCT
                TRIM(t.subject_id) AS subject_id,
                COALESCE(
                    NULLIF(TRIM(s.subject_name), ''),
                    TRIM(t.subject_id)
                ) AS subject_name,
                COALESCE(
                    NULLIF(TRIM(s.type), ''),
                    NULLIF(TRIM(t.type), ''),
                    'THEORY'
                ) AS subject_type
            FROM timetable_slots t
            LEFT JOIN subjects s
                ON LOWER(TRIM(s.subject_id))
                 = LOWER(TRIM(t.subject_id))
            WHERE LOWER(TRIM(COALESCE(t.faculty_id, '')))
                    = LOWER(TRIM(%s))
              AND LOWER(TRIM(COALESCE(t.department, '')))
                    = LOWER(TRIM(%s))
              AND LOWER(TRIM(COALESCE(t.semester, '')))
                    = LOWER(TRIM(%s))
              AND t.subject_id IS NOT NULL
              AND TRIM(t.subject_id) <> ''
              AND UPPER(
                    TRIM(
                        COALESCE(
                            NULLIF(TRIM(t.type), ''),
                            NULLIF(TRIM(s.type), ''),
                            'THEORY'
                        )
                    )
                  ) NOT IN (
                      'LAB',
                      'PRACTICAL',
                      'PRACTICALS',
                      'WORKSHOP'
                  )
              AND UPPER(TRIM(t.subject_id)) NOT LIKE '%%_P'
            ORDER BY
                COALESCE(
                    NULLIF(TRIM(s.subject_name), ''),
                    TRIM(t.subject_id)
                ),
                TRIM(t.subject_id)
        """, (
            faculty_id,
            department,
            semester,
        ))

        subjects = []
        seen = set()

        for row in cur.fetchall():
            subject_id = str(row[0] or "").strip()
            if not subject_id:
                continue

            key = subject_id.lower()
            if key in seen:
                continue

            seen.add(key)
            subjects.append({
                "subject_id": subject_id,
                "subject_name": str(row[1] or subject_id).strip(),
                "type": str(row[2] or "THEORY").strip(),
            })

        print(
            "📚 HOUSE TEST THEORY SUBJECTS → "
            f"Faculty={faculty_id} | "
            f"Department={department} | "
            f"Semester={semester} | "
            f"Subjects={len(subjects)}"
        )

        return {
            "status": "success",
            "faculty_id": faculty_id,
            "department": department,
            "semester": semester,
            "subjects": subjects,
        }

    except Exception as e:
        print("❌ HOUSE TEST SUBJECTS ERROR:", e)
        raise HTTPException(
            status_code=500,
            detail=f"Failed to load house test subjects: {str(e)}",
        )
    finally:
        release_db(conn)


@app.get("/house-test-marks")
def get_house_test_marks(
    faculty_id: str,
    department: str,
    semester: str,
    subject_id: str,
):
    """
    Load saved House Test marks.

    House Test has one fixed exam type:
        House Test

    No section is used.
    """
    faculty_id = str(faculty_id or "").strip()
    department = str(department or "").strip()
    semester = str(semester or "").strip()
    subject_id = str(subject_id or "").strip()

    if not faculty_id:
        raise HTTPException(status_code=400, detail="faculty_id is required")
    if not department:
        raise HTTPException(status_code=400, detail="department is required")
    if not semester:
        raise HTTPException(status_code=400, detail="semester is required")
    if not subject_id:
        raise HTTPException(status_code=400, detail="subject_id is required")

    exam_type = "House Test"

    conn = connect_db()
    cur = conn.cursor()

    try:
        _verify_class_test_subject_assignment(
            cur,
            faculty_id,
            department,
            semester,
            subject_id,
        )

        cur.execute("""
            SELECT
                st.sbrn,
                em.marks,
                em.max_marks,
                em.exam_date,
                em.version
            FROM students st
            LEFT JOIN exam_marks em
              ON LOWER(TRIM(em.sbrn))
                   = LOWER(TRIM(st.sbrn))
             AND LOWER(TRIM(em.semester))
                   = LOWER(TRIM(%s))
             AND LOWER(TRIM(em.exam_type))
                   = LOWER(TRIM(%s))
             AND LOWER(TRIM(COALESCE(em.subject_id, '')))
                   = LOWER(TRIM(%s))
            WHERE LOWER(TRIM(COALESCE(st.department, '')))
                    = LOWER(TRIM(%s))
              AND LOWER(TRIM(COALESCE(st.semester, '')))
                    = LOWER(TRIM(%s))
              AND COALESCE(st.status_locked, 0) = 0
              AND UPPER(
                    TRIM(
                        COALESCE(st.academic_status, 'ACTIVE')
                    )
                  ) = 'ACTIVE'
            ORDER BY
                st.sr_no ASC,
                st.sbrn ASC,
                em.id DESC
        """, (
            semester,
            exam_type,
            subject_id,
            department,
            semester,
        ))

        rows = []
        seen = set()
        max_marks = None

        for row in cur.fetchall():
            sbrn = str(row[0] or "").strip()
            if not sbrn or sbrn.lower() in seen:
                continue

            seen.add(sbrn.lower())

            if row[2] is not None and max_marks is None:
                try:
                    max_marks = int(row[2])
                except (TypeError, ValueError):
                    max_marks = None

            rows.append({
                "sbrn": sbrn,
                "marks": row[1],
                "max_marks": row[2],
                "exam_date": (
                    row[3].isoformat()
                    if hasattr(row[3], "isoformat")
                    else row[3]
                ),
                "version": row[4],
            })

        return {
            "status": "success",
            "faculty_id": faculty_id,
            "department": department,
            "semester": semester,
            "subject_id": subject_id,
            "test_number": exam_type,
            "max_marks": max_marks,
            "students": rows,
        }

    except HTTPException:
        raise
    except Exception as e:
        print("❌ HOUSE TEST MARKS GET ERROR:", e)
        raise HTTPException(
            status_code=500,
            detail=f"Failed to load house test marks: {str(e)}",
        )
    finally:
        release_db(conn)


@app.post("/house-test-marks")
def save_house_test_marks(payload: dict = Body(...)):
    """
    Save House Test marks for the complete active class.

    Blank/null marks clear the saved value.
    There is intentionally NO section field.
    The fixed exam_type is "House Test".
    """
    if not isinstance(payload, dict):
        raise HTTPException(status_code=400, detail="Invalid payload")

    faculty_id = str(payload.get("faculty_id") or "").strip()
    department = str(payload.get("department") or "").strip()
    semester = str(payload.get("semester") or "").strip()
    subject_id = str(payload.get("subject_id") or "").strip()
    exam_type = "House Test"

    if not faculty_id:
        raise HTTPException(status_code=400, detail="faculty_id is required")
    if not department:
        raise HTTPException(status_code=400, detail="department is required")
    if not semester:
        raise HTTPException(status_code=400, detail="semester is required")
    if not subject_id:
        raise HTTPException(status_code=400, detail="subject_id is required")

    raw_max_marks = payload.get("max_marks", 20)

    try:
        max_marks_float = float(raw_max_marks)
        if not max_marks_float.is_integer():
            raise ValueError
        max_marks = int(max_marks_float)
    except (TypeError, ValueError):
        raise HTTPException(
            status_code=400,
            detail="max_marks must be a whole number",
        )

    if max_marks <= 0:
        raise HTTPException(
            status_code=400,
            detail="max_marks must be greater than zero",
        )

    students_payload = payload.get("students")

    if not isinstance(students_payload, list):
        raise HTTPException(
            status_code=400,
            detail="students must be a list",
        )

    conn = connect_db()
    cur = conn.cursor()

    try:
        _verify_class_test_subject_assignment(
            cur,
            faculty_id,
            department,
            semester,
            subject_id,
        )

        cur.execute("""
            SELECT sbrn
            FROM students
            WHERE LOWER(TRIM(COALESCE(department, '')))
                    = LOWER(TRIM(%s))
              AND LOWER(TRIM(COALESCE(semester, '')))
                    = LOWER(TRIM(%s))
              AND COALESCE(status_locked, 0) = 0
              AND UPPER(
                    TRIM(
                        COALESCE(academic_status, 'ACTIVE')
                    )
                  ) = 'ACTIVE'
        """, (department, semester))

        active_sbrns = {
            str(row[0] or "").strip().lower()
            for row in cur.fetchall()
            if str(row[0] or "").strip()
        }

        now = datetime.now()
        saved = 0
        cleared = 0

        for index, item in enumerate(students_payload, start=1):
            if not isinstance(item, dict):
                raise HTTPException(
                    status_code=400,
                    detail=f"Invalid student row {index}",
                )

            sbrn = str(item.get("sbrn") or "").strip()

            if not sbrn:
                continue

            if sbrn.lower() not in active_sbrns:
                raise HTTPException(
                    status_code=400,
                    detail=(
                        f"Student {sbrn} is not an active student "
                        "of the selected department and semester."
                    ),
                )

            marks = item.get("marks")

            if marks is None or (
                isinstance(marks, str) and not marks.strip()
            ):
                numeric_marks = None
            else:
                try:
                    numeric_value = float(marks)

                    if not numeric_value.is_integer():
                        raise HTTPException(
                            status_code=400,
                            detail=f"Marks must be a whole number for {sbrn}.",
                        )

                    numeric_marks = int(numeric_value)

                except HTTPException:
                    raise
                except (TypeError, ValueError):
                    raise HTTPException(
                        status_code=400,
                        detail=f"Invalid marks for {sbrn}.",
                    )

                if numeric_marks < 0 or numeric_marks > max_marks:
                    raise HTTPException(
                        status_code=400,
                        detail=(
                            f"Marks for {sbrn} must be between "
                            f"0 and {max_marks}."
                        ),
                    )

            cur.execute("""
                SELECT id, version
                FROM exam_marks
                WHERE LOWER(TRIM(sbrn))
                        = LOWER(TRIM(%s))
                  AND LOWER(TRIM(semester))
                        = LOWER(TRIM(%s))
                  AND LOWER(TRIM(exam_type))
                        = LOWER(TRIM(%s))
                  AND LOWER(TRIM(COALESCE(subject_id, '')))
                        = LOWER(TRIM(%s))
                ORDER BY id DESC
                LIMIT 1
            """, (
                sbrn,
                semester,
                exam_type,
                subject_id,
            ))

            existing = cur.fetchone()

            if numeric_marks is None:
                if existing is not None:
                    cur.execute(
                        "DELETE FROM exam_marks WHERE id = %s",
                        (existing[0],),
                    )
                    cleared += 1
                continue

            if existing is not None:
                cur.execute("""
                    UPDATE exam_marks
                    SET
                        marks = %s,
                        max_marks = %s,
                        last_updated = %s,
                        version = COALESCE(version, 0) + 1,
                        sync_pending = 0
                    WHERE id = %s
                """, (
                    numeric_marks,
                    max_marks,
                    now,
                    existing[0],
                ))
            else:
                cur.execute("SELECT pg_advisory_xact_lock(7465321)")

                cur.execute("""
                    SELECT COALESCE(MAX(id), 0) + 1
                    FROM exam_marks
                """)
                next_id_row = cur.fetchone()
                next_id = (
                    int(next_id_row[0])
                    if next_id_row and next_id_row[0] is not None
                    else 1
                )

                cur.execute("""
                    INSERT INTO exam_marks
                    (
                        id,
                        sbrn,
                        semester,
                        exam_type,
                        subject_id,
                        marks,
                        max_marks,
                        exam_date,
                        last_updated,
                        version,
                        sync_pending
                    )
                    VALUES
                    (
                        %s,
                        %s,
                        %s,
                        %s,
                        %s,
                        %s,
                        %s,
                        NULL,
                        %s,
                        1,
                        0
                    )
                """, (
                    next_id,
                    sbrn,
                    semester,
                    exam_type,
                    subject_id,
                    numeric_marks,
                    max_marks,
                    now,
                ))

                try:
                    cur.execute("""
                        SELECT pg_get_serial_sequence(
                            'exam_marks',
                            'id'
                        )
                    """)
                    sequence_row = cur.fetchone()

                    if sequence_row and sequence_row[0]:
                        cur.execute(
                            "SELECT setval(%s, %s, true)",
                            (
                                sequence_row[0],
                                next_id,
                            ),
                        )
                except Exception as sequence_error:
                    print(
                        "⚠️ HOUSE TEST sequence sync skipped:",
                        sequence_error,
                    )

            saved += 1

        conn.commit()

        try:
            import asyncio

            try:
                loop = asyncio.get_running_loop()
                loop.create_task(broadcast_event("exam_marks"))
            except RuntimeError:
                pass
        except Exception as broadcast_error:
            print(
                "⚠️ HOUSE TEST broadcast skipped:",
                broadcast_error,
            )

        print(
            "💾 HOUSE TEST MARKS SAVED → "
            f"Faculty={faculty_id} | "
            f"Department={department} | "
            f"Semester={semester} | "
            f"Subject={subject_id} | "
            f"Exam={exam_type} | "
            f"Max={max_marks} | "
            f"Saved={saved} | "
            f"Cleared={cleared}"
        )

        return {
            "status": "success",
            "message": "House Test marks saved successfully",
            "faculty_id": faculty_id,
            "department": department,
            "semester": semester,
            "subject_id": subject_id,
            "test_number": exam_type,
            "max_marks": max_marks,
            "saved": saved,
            "cleared": cleared,
        }

    except HTTPException:
        conn.rollback()
        raise
    except Exception as e:
        conn.rollback()
        print("❌ HOUSE TEST MARKS SAVE ERROR:", e)
        raise HTTPException(
            status_code=500,
            detail=f"Failed to save house test marks: {str(e)}",
        )
    finally:
        release_db(conn)


@app.get("/students")
def get_students(
    department: str,
    semester: str,
    section: str
):
    """
    Return students for the selected department, semester and section.

    THEORY:
        section = "all"
        → return all active students for the department + semester.

    PRACTICAL:
        section = "A" / "B" / etc.
        → return only students belonging to that section.

    Manually detained/locked students are excluded.

    IMPORTANT:
        sr_no is the permanently allocated student serial number.
        It is returned to Flutter so Section B continues from
        Section A instead of restarting from 1.
    """

    # ======================================================
    # NORMALIZE INPUT
    # ======================================================

    department = str(
        department or ""
    ).strip()

    semester = str(
        semester or ""
    ).strip()

    section = str(
        section or ""
    ).strip()

    if not department:
        raise HTTPException(
            status_code=400,
            detail="Department is required"
        )

    if not semester:
        raise HTTPException(
            status_code=400,
            detail="Semester is required"
        )

    if not section:
        raise HTTPException(
            status_code=400,
            detail="Section is required"
        )

    # ======================================================
    # DATABASE
    # ======================================================

    conn = connect_db()
    cur = conn.cursor()

    try:

        # ==================================================
        # THEORY
        # section = all
        #
        # Do NOT filter by section.
        # ==================================================

        if section.lower() == "all":

            cur.execute("""
                SELECT
                    sbrn,
                    name,
                    department,
                    semester,
                    section,
                    sr_no
                FROM students
                WHERE
                    LOWER(
                        TRIM(
                            COALESCE(department, '')
                        )
                    )
                    =
                    LOWER(
                        TRIM(%s)
                    )

                    AND

                    LOWER(
                        TRIM(
                            COALESCE(semester, '')
                        )
                    )
                    =
                    LOWER(
                        TRIM(%s)
                    )

                    AND

                    COALESCE(
                        status_locked,
                        0
                    ) = 0

                    AND

                    UPPER(
                        TRIM(
                            COALESCE(
                                academic_status,
                                'ACTIVE'
                            )
                        )
                    )
                    =
                    'ACTIVE'

                ORDER BY
                    sr_no ASC,
                    sbrn ASC
            """, (
                department,
                semester
            ))

        # ==================================================
        # PRACTICAL
        # section = A / B / etc.
        #
        # Filter by section.
        # ==================================================

        else:

            cur.execute("""
                SELECT
                    sbrn,
                    name,
                    department,
                    semester,
                    section,
                    sr_no
                FROM students
                WHERE
                    LOWER(
                        TRIM(
                            COALESCE(department, '')
                        )
                    )
                    =
                    LOWER(
                        TRIM(%s)
                    )

                    AND

                    LOWER(
                        TRIM(
                            COALESCE(semester, '')
                        )
                    )
                    =
                    LOWER(
                        TRIM(%s)
                    )

                    AND

                    LOWER(
                        TRIM(
                            COALESCE(section, '')
                        )
                    )
                    =
                    LOWER(
                        TRIM(%s)
                    )

                    AND

                    COALESCE(
                        status_locked,
                        0
                    ) = 0

                    AND

                    UPPER(
                        TRIM(
                            COALESCE(
                                academic_status,
                                'ACTIVE'
                            )
                        )
                    )
                    =
                    'ACTIVE'

                ORDER BY
                    sr_no ASC,
                    sbrn ASC
            """, (
                department,
                semester,
                section
            ))

        rows = cur.fetchall()

        # ==================================================
        # RESPONSE
        # ==================================================

        return [
            {
                "sbrn": r[0],
                "name": r[1],
                "department": r[2],
                "semester": r[3],
                "section": r[4],
                "sr_no": r[5]
            }
            for r in rows
        ]

    except Exception as e:

        print(
            "❌ /students ERROR:",
            str(e)
        )

        raise HTTPException(
            status_code=500,
            detail=str(e)
        )

    finally:

        release_db(conn)

from fastapi import Body, HTTPException

# ======================================================
# 🔥 DELETE STUDENT (CLOUD SIDE)
# ======================================================

@app.delete("/delete/students/{sbrn}")
def delete_student(sbrn: str):

    conn = connect_db()
    cur = conn.cursor()

    try:
        cur.execute("""
            DELETE FROM students
            WHERE sbrn = %s
        """, (sbrn,))

        conn.commit()

        if cur.rowcount == 0:
            raise HTTPException(status_code=404, detail="Student not found")

        return {
            "status": "deleted",
            "sbrn": sbrn
        }

    except Exception as e:
        conn.rollback()
        raise HTTPException(status_code=500, detail=str(e))

    finally:
        release_db(conn)

# ======================================================
# 🔥 GENERIC CLOUD DELETE
# ======================================================

@app.delete("/delete/{table}/{row_id}")
def delete_cloud_row(table: str, row_id: str):

    conn = connect_db()
    cur = conn.cursor()

    # --------------------------------------------------
    # SECURITY: ONLY ALLOW REAL APPLICATION TABLES
    # --------------------------------------------------
    allowed_tables = {
        "holidays",
        "rooms",
        "students",
        "subjects",
        "faculty",
        "faculty_subject_map",
        "subject_semester_map",
        "timetable_slots",
        "attendance_daily",
        "activity_attendance",
        "results_semester",
        "result_subjects",
        "exam_marks",

        # 🔥 EXAM SCHEDULE
        "exams",

        "master_attendance",
        "faculty_leave_substitute",
    }

    if table not in allowed_tables:

        release_db(conn)

        raise HTTPException(
            status_code=403,
            detail=f"Table '{table}' is not allowed for DELETE."
        )

    try:

        # --------------------------------------------------
        # HOLIDAYS
        # --------------------------------------------------
        if table == "holidays":

            cur.execute(
                """
                DELETE FROM holidays
                WHERE date = %s
                """,
                (row_id,)
            )

            deleted_rows = cur.rowcount

        # --------------------------------------------------
        # STUDENTS
        # --------------------------------------------------
        elif table == "students":

            cur.execute(
                """
                DELETE FROM students
                WHERE sbrn = %s
                """,
                (row_id,)
            )

            deleted_rows = cur.rowcount

        # --------------------------------------------------
        # ROOMS
        # --------------------------------------------------
        elif table == "rooms":

            cur.execute(
                """
                DELETE FROM rooms
                WHERE room_id = %s
                """,
                (row_id,)
            )

            deleted_rows = cur.rowcount

        # --------------------------------------------------
        # SUBJECTS
        # --------------------------------------------------
        elif table == "subjects":

            cur.execute(
                """
                DELETE FROM subjects
                WHERE subject_id = %s
                """,
                (row_id,)
            )

            deleted_rows = cur.rowcount

        # --------------------------------------------------
        # FACULTY
        # --------------------------------------------------
        elif table == "faculty":

            cur.execute(
                """
                DELETE FROM faculty
                WHERE faculty_id = %s
                """,
                (row_id,)
            )

            deleted_rows = cur.rowcount

        # --------------------------------------------------
        # EXAM SCHEDULE
        # --------------------------------------------------
        # IMPORTANT:
        #
        # Desktop sync sends:
        #
        #     table = "exams"
        #     row_id = exams.id
        #
        # Therefore the Cloud exam schedule must be
        # deleted using the PostgreSQL "id" column.
        #
        # exam_marks are NOT touched.
        # --------------------------------------------------
        elif table == "exams":

            try:
                exam_id = int(str(row_id).strip())
            except Exception:

                raise HTTPException(
                    status_code=400,
                    detail=(
                        "Invalid exams DELETE id. "
                        "Expected numeric exam id."
                    )
                )

            print("\n" + "=" * 80)
            print("🗑 EXAM SCHEDULE CLOUD DELETE")
            print(
                f"   Exam ID : {exam_id}"
            )
            print("=" * 80)

            cur.execute(
                """
                DELETE FROM exams
                WHERE id = %s
                """,
                (exam_id,)
            )

            deleted_rows = cur.rowcount

            print(
                f"🗑 EXAM SCHEDULE ROWS DELETED: "
                f"{deleted_rows}"
            )

        # --------------------------------------------------
        # FACULTY SUBJECT MAP
        # --------------------------------------------------
        elif table == "faculty_subject_map":

            import json

            # faculty_subject_map does NOT have an "id"
            # column in PostgreSQL.
            #
            # Its PRIMARY KEY is:
            #
            # faculty_id
            # subject_id
            # semester
            # department
            # section
            #
            # Therefore row_id must contain the complete
            # composite key as JSON.

            try:
                key_data = json.loads(row_id)

            except Exception as e:

                raise HTTPException(
                    status_code=400,
                    detail=(
                        "Invalid faculty_subject_map "
                        f"DELETE key: {e}"
                    )
                )

            faculty_id = str(
                key_data.get("faculty_id", "")
            ).strip()

            subject_id = str(
                key_data.get("subject_id", "")
            ).strip()

            semester = str(
                key_data.get("semester", "")
            ).strip()

            department = str(
                key_data.get("department", "")
            ).strip()

            section = str(
                key_data.get("section", "")
            ).strip()

            if not (
                faculty_id
                and subject_id
                and semester
                and department
                and section
            ):

                raise HTTPException(
                    status_code=400,
                    detail=(
                        "Incomplete faculty_subject_map "
                        "DELETE key. Required: "
                        "faculty_id, subject_id, semester, "
                        "department, section."
                    )
                )

            print("\n" + "=" * 80)
            print("🗑 FACULTY SUBJECT MAP CLOUD DELETE")
            print(
                f"   Faculty    : {faculty_id}"
            )
            print(
                f"   Subject    : {subject_id}"
            )
            print(
                f"   Department : {department}"
            )
            print(
                f"   Semester   : {semester}"
            )
            print(
                f"   Section    : {section}"
            )
            print("=" * 80)

            cur.execute(
                """
                DELETE FROM faculty_subject_map
                WHERE faculty_id = %s
                  AND subject_id = %s
                  AND semester = %s
                  AND department = %s
                  AND section = %s
                """,
                (
                    faculty_id,
                    subject_id,
                    semester,
                    department,
                    section
                )
            )

            deleted_rows = cur.rowcount

            print(
                f"🗑 FACULTY SUBJECT MAP "
                f"ROWS DELETED: {deleted_rows}"
            )

        # --------------------------------------------------
        # FACULTY LEAVE / SUBSTITUTE
        # --------------------------------------------------
        elif table == "faculty_leave_substitute":

            import json

            # The substitution table uses a logical identity
            # rather than relying on a SQLite/PostgreSQL
            # auto-increment ID.
            #
            # The desktop queue may therefore send row_id
            # as JSON.
            #
            # Supported row_id formats:
            #
            #   1. JSON logical key
            #   2. Numeric cloud id

            deleted_rows = 0

            key_data = None

            try:
                key_data = json.loads(row_id)

            except Exception:
                key_data = None

            if isinstance(key_data, dict):

                department = str(
                    key_data.get("department", "")
                ).strip()

                semester = str(
                    key_data.get("semester", "")
                ).strip()

                class_date = str(
                    key_data.get("class_date", "")
                ).strip()

                period_no = key_data.get("period_no")

                section = str(
                    key_data.get("section", "")
                ).strip()

                subject_id = str(
                    key_data.get("subject_id", "")
                ).strip()

                original_faculty_id = str(
                    key_data.get("original_faculty_id", "")
                ).strip()

                if not all([
                    department,
                    semester,
                    class_date,
                    period_no is not None,
                    section,
                    subject_id,
                    original_faculty_id,
                ]):

                    raise HTTPException(
                        status_code=400,
                        detail=(
                            "Incomplete faculty_leave_substitute "
                            "DELETE key. Required: department, "
                            "semester, class_date, period_no, "
                            "section, subject_id, "
                            "original_faculty_id."
                        )
                    )

                print("\n" + "=" * 80)
                print(
                    "🗑 FACULTY LEAVE / SUBSTITUTE "
                    "CLOUD DELETE"
                )
                print(
                    f"   Department           : {department}"
                )
                print(
                    f"   Semester             : {semester}"
                )
                print(
                    f"   Class Date           : {class_date}"
                )
                print(
                    f"   Period               : {period_no}"
                )
                print(
                    f"   Section              : {section}"
                )
                print(
                    f"   Subject              : {subject_id}"
                )
                print(
                    f"   Original Faculty     : "
                    f"{original_faculty_id}"
                )
                print("=" * 80)

                cur.execute(
                    """
                    DELETE FROM faculty_leave_substitute
                    WHERE department = %s
                      AND semester = %s
                      AND class_date = %s
                      AND period_no = %s
                      AND section = %s
                      AND subject_id = %s
                      AND original_faculty_id = %s
                    """,
                    (
                        department,
                        semester,
                        class_date,
                        period_no,
                        section,
                        subject_id,
                        original_faculty_id,
                    )
                )

                deleted_rows = cur.rowcount

            else:

                # Fallback for installations where the cloud
                # table exposes an integer/surrogate id.
                try:

                    numeric_id = int(
                        str(row_id).strip()
                    )

                except Exception:

                    raise HTTPException(
                        status_code=400,
                        detail=(
                            "Invalid "
                            "faculty_leave_substitute "
                            "DELETE key. Expected "
                            "logical-key JSON or numeric id."
                        )
                    )

                cur.execute(
                    """
                    DELETE FROM faculty_leave_substitute
                    WHERE id = %s
                    """,
                    (numeric_id,)
                )

                deleted_rows = cur.rowcount

            print(
                f"🗑 FACULTY LEAVE / SUBSTITUTE "
                f"ROWS DELETED: {deleted_rows}"
            )

        # --------------------------------------------------
        # GENERIC FALLBACK
        # --------------------------------------------------
        else:

            # For tables not having a special key above,
            # use the standard "id" primary key.

            cur.execute(
                f"""
                DELETE FROM "{table}"
                WHERE id = %s
                """,
                (row_id,)
            )

            deleted_rows = cur.rowcount

        # --------------------------------------------------
        # COMMIT
        # --------------------------------------------------
        conn.commit()

        # --------------------------------------------------
        # IDEMPOTENT DELETE
        # --------------------------------------------------
        #
        # If the row is already gone, that is still a
        # successful final state.
        #
        # This prevents permanent retry loops.
        # --------------------------------------------------

        print(
            f"🗑 CLOUD DELETE → "
            f"{table}:{row_id} "
            f"(rows={deleted_rows})"
        )

        return {
            "status": "deleted",
            "table": table,
            "row_id": row_id,
            "rows_deleted": deleted_rows
        }

    except HTTPException:

        conn.rollback()
        raise

    except Exception as e:

        conn.rollback()

        print(
            f"❌ CLOUD DELETE FAILED → "
            f"{table}:{row_id}: {e}"
        )

        raise HTTPException(
            status_code=500,
            detail=str(e)
        )

    finally:

        release_db(conn)


# ======================================================
# CHECK ATTENDANCE EXISTS (FIXED)
# ======================================================

@app.get("/attendance-exists")
def attendance_exists(
    department: str,
    semester: str,
    section: str,
    subject: str,
    date: str
):

    conn = connect_db()
    cur = conn.cursor()

    try:
        # attendance_daily does not store department.
        # Department is resolved through the student record.
        cur.execute("""
            SELECT 1
            FROM attendance_daily a
            INNER JOIN students s ON s.sbrn = a.sbrn
            WHERE LOWER(TRIM(s.department)) = LOWER(TRIM(%s))
              AND LOWER(TRIM(a.semester))   = LOWER(TRIM(%s))
              AND LOWER(TRIM(a.subject_id)) = LOWER(TRIM(%s))
              AND a.class_date = %s
              AND LOWER(TRIM(a.section))    = LOWER(TRIM(%s))
            LIMIT 1
        """, (
            department,
            semester,
            subject,
            date,
            section
        ))

        exists = cur.fetchone() is not None

        return {"exists": exists}

    finally:
        release_db(conn)

# ======================================================
# 🛠 WORKSHOP ATTENDANCE
# ======================================================

@app.post("/workshop/attendance")
def mark_workshop_attendance(data: dict = Body(...)):
    """
    Workshop Staff Attendance

    Expected payload:
    {
        "department": "Civil Engineering",
        "semester": "1st Semester",
        "workshop": "Computer Workshop",
        "group": "Group 1",
        "date": "2026-09-20",
        "attendance": [
            {
                "sbrn": "STUDENT_SBRN",
                "present": true
            }
        ]
    }

    Workshop subject is always:
        WORKSHOP_PRACTICE

    Student identity:
        SBRN
    """

    conn = connect_db()
    cur = conn.cursor()

    try:

        # --------------------------------------------------
        # 1️⃣ READ AND VALIDATE DATA
        # --------------------------------------------------

        department = str(
            data.get("department", "")
        ).strip()

        semester = str(
            data.get("semester", "")
        ).strip()

        workshop = str(
            data.get("workshop", "")
        ).strip()

        group = str(
            data.get("group", "")
        ).strip()

        class_date = str(
            data.get("date", "")
        ).strip()

        attendance_records = data.get(
            "attendance",
            []
        )

        if not department:
            raise HTTPException(
                status_code=400,
                detail="Department is required"
            )

        if not semester:
            raise HTTPException(
                status_code=400,
                detail="Semester is required"
            )

        if not workshop:
            raise HTTPException(
                status_code=400,
                detail="Workshop is required"
            )

        if not group:
            raise HTTPException(
                status_code=400,
                detail="Workshop group is required"
            )

        if not class_date:
            raise HTTPException(
                status_code=400,
                detail="Date is required"
            )

        if not isinstance(attendance_records, list):
            raise HTTPException(
                status_code=400,
                detail="Attendance must be a list"
            )

        # --------------------------------------------------
        # 2️⃣ VALIDATE DATE
        # --------------------------------------------------

        try:
            attendance_date = datetime.strptime(
                class_date,
                "%Y-%m-%d"
            ).date()

        except ValueError:
            raise HTTPException(
                status_code=400,
                detail="Invalid date format. Use YYYY-MM-DD"
            )

        # --------------------------------------------------
        # 3️⃣ WORKING DAY CHECK
        # --------------------------------------------------

        if not is_working_day(
            attendance_date,
            department,
            semester
        ):
            return {
                "status": "holiday",
                "message": (
                    "Workshop attendance cannot be "
                    "marked on a holiday"
                )
            }

        # --------------------------------------------------
        # 4️⃣ FIXED WORKSHOP SUBJECT
        # --------------------------------------------------

        semester_key = semester.strip().lower()

        if semester_key == "1st semester":
            workshop_subject_id = "EWP1_P"

        elif semester_key == "2nd semester":
            workshop_subject_id = "EWP2_P"

        else:
            raise HTTPException(
                status_code=400,
                detail=(
                    "Engineering Workshop Practice is configured "
                    f"only for 1st and 2nd Semester, not {semester}"
                )
            )

        workshop_subject_name = "Engineering Workshop Practice"

        # --------------------------------------------------
        # 5️⃣ VERIFY STUDENTS BELONG TO SELECTED GROUP
        #
        # student_group is already available in students.
        # --------------------------------------------------

        valid_sbrns = set()

        if attendance_records:

            requested_sbrns = []

            for record in attendance_records:

                if not isinstance(record, dict):
                    continue

                sbrn = str(
                    record.get("sbrn", "")
                ).strip()

                if sbrn:
                    requested_sbrns.append(sbrn)

            if requested_sbrns:

                cur.execute(
                    """
                    SELECT sbrn
                    FROM students
                    WHERE sbrn = ANY(%s)
                      AND LOWER(TRIM(department))
                          = LOWER(TRIM(%s))
                      AND LOWER(TRIM(semester))
                          = LOWER(TRIM(%s))
                      AND LOWER(TRIM(student_group))
                          = LOWER(TRIM(%s))
                    """,
                    (
                        requested_sbrns,
                        department,
                        semester,
                        group
                    )
                )

                valid_sbrns = {
                    str(row[0]).strip()
                    for row in cur.fetchall()
                }

        # --------------------------------------------------
        # 6️⃣ DO NOT ALLOW EMPTY / INVALID STUDENTS
        # --------------------------------------------------

        if not valid_sbrns:
            return {
                "status": "no_students",
                "message": (
                    "No valid students found for "
                    f"{group}"
                )
            }

        # --------------------------------------------------
        # 7️⃣ PERMANENT DAILY LOCK
        #
        # Once Workshop Practice attendance has been
        # saved for this group/date, don't overwrite it.
        # --------------------------------------------------

        cur.execute(
            """
            SELECT 1
            FROM attendance_daily a
            INNER JOIN students s
                ON s.sbrn = a.sbrn
            WHERE LOWER(TRIM(s.department))
                    = LOWER(TRIM(%s))
              AND LOWER(TRIM(a.semester))
                    = LOWER(TRIM(%s))
              AND LOWER(TRIM(a.subject_id))
                    = LOWER(TRIM(%s))
              AND a.class_date = %s
              AND LOWER(TRIM(s.student_group))
                    = LOWER(TRIM(%s))
            LIMIT 1
            """,
            (
                department,
                semester,
                workshop_subject_id,
                attendance_date,
                group
            )
        )

        if cur.fetchone():

            return {
                "status": "already_marked",
                "message": (
                    "Workshop attendance already marked "
                    "for this group and date."
                )
            }

        # --------------------------------------------------
        # 8️⃣ SAVE ATTENDANCE
        # --------------------------------------------------

        rows_saved = 0

        for record in attendance_records:

            if not isinstance(record, dict):
                continue

            sbrn = str(
                record.get("sbrn", "")
            ).strip()

            if not sbrn:
                continue

            # Security check:
            # only students from selected workshop group
            # can be inserted.
            if sbrn not in valid_sbrns:
                continue

            present = bool(
                record.get("present", False)
            )

            cur.execute(
                """
                INSERT INTO attendance_daily
                (
                    sbrn,
                    subject_id,
                    subject,
                    semester,
                    section,
                    class_date,
                    attended,
                    periods,
                    last_updated
                )
                VALUES
                (
                    %s,
                    %s,
                    %s,
                    %s,
                    %s,
                    %s,
                    %s,
                    %s,
                    CURRENT_TIMESTAMP
                )
                ON CONFLICT
                (
                    sbrn,
                    subject_id,
                    semester,
                    section,
                    class_date
                )
                DO UPDATE SET
                    attended = EXCLUDED.attended,
                    periods = EXCLUDED.periods,
                    last_updated = EXCLUDED.last_updated
                """,
                (
                    sbrn,
                    workshop_subject_id,
                    workshop_subject_name,
                    semester,
                    group,
                    attendance_date,
                    1 if present else 0,
                    1
                )
            )

            rows_saved += 1

        # --------------------------------------------------
        # 9️⃣ NOTHING SAVED
        # --------------------------------------------------

        if rows_saved == 0:

            conn.rollback()

            return {
                "status": "no_valid_data",
                "message": "No valid attendance records received."
            }

        # --------------------------------------------------
        # 🔟 COMMIT
        # --------------------------------------------------

        conn.commit()

        # --------------------------------------------------
        # 🔔 REALTIME UPDATE
        # --------------------------------------------------

        try:

            loop = asyncio.get_running_loop()

            loop.create_task(
                broadcast_event(
                    "attendance_daily"
                )
            )

        except RuntimeError:
            pass

        # --------------------------------------------------
        # 1️⃣1️⃣ SUCCESS
        # --------------------------------------------------

        print()
        print("=" * 70)
        print("🛠 WORKSHOP ATTENDANCE SAVED")
        print("=" * 70)
        print("Department :", department)
        print("Semester   :", semester)
        print("Workshop   :", workshop)
        print("Group      :", group)
        print("Date       :", class_date)
        print("Students   :", rows_saved)
        print("=" * 70)

        return {
            "status": "saved",
            "subject_id": workshop_subject_id,
            "subject": workshop_subject_name,
            "workshop": workshop,
            "group": group,
            "date": class_date,
            "students_saved": rows_saved
        }

    except HTTPException:
        conn.rollback()
        raise

    except Exception as e:

        conn.rollback()

        print(
            "❌ WORKSHOP ATTENDANCE ERROR:",
            str(e)
        )

        raise HTTPException(
            status_code=500,
            detail=str(e)
        )

    finally:
        release_db(conn)


# ======================================================
# 🛠 WORKSHOP ATTENDANCE EXISTS
# ======================================================

@app.get("/workshop/attendance-exists")
def workshop_attendance_exists(
    department: str,
    semester: str,
    group: str,
    date: str
):
    conn = connect_db()
    cur = conn.cursor()

    try:

        # --------------------------------------------------
        # 1️⃣ RESOLVE ACTUAL WORKSHOP SUBJECT ID
        # --------------------------------------------------

        semester_key = semester.strip().lower()

        if semester_key == "1st semester":
            workshop_subject_id = "EWP1_P"

        elif semester_key == "2nd semester":
            workshop_subject_id = "EWP2_P"

        else:
            raise HTTPException(
                status_code=400,
                detail=(
                    "Engineering Workshop Practice is configured "
                    f"only for 1st and 2nd Semester, not {semester}"
                )
            )

        # --------------------------------------------------
        # 2️⃣ CHECK ATTENDANCE
        # --------------------------------------------------

        cur.execute(
            """
            SELECT 1
            FROM attendance_daily a
            INNER JOIN students s
                ON s.sbrn = a.sbrn
            WHERE LOWER(TRIM(s.department))
                    = LOWER(TRIM(%s))
              AND LOWER(TRIM(a.semester))
                    = LOWER(TRIM(%s))
              AND LOWER(TRIM(a.subject_id))
                    = LOWER(TRIM(%s))
              AND DATE(a.class_date)
                    = DATE(%s)
              AND LOWER(TRIM(s.student_group))
                    = LOWER(TRIM(%s))
            LIMIT 1
            """,
            (
                department,
                semester,
                workshop_subject_id,
                date,
                group,
            )
        )

        exists = cur.fetchone() is not None

        # --------------------------------------------------
        # 3️⃣ DEBUG LOG
        # --------------------------------------------------

        print(
            "🔎 WORKSHOP ATTENDANCE EXISTS → "
            f"Department={department} | "
            f"Semester={semester} | "
            f"Subject={workshop_subject_id} | "
            f"Group={group} | "
            f"Date={date} | "
            f"Exists={exists}"
        )

        return {
            "exists": exists
        }

    except HTTPException:
        raise

    except Exception as e:
        print(
            "❌ WORKSHOP ATTENDANCE EXISTS ERROR:",
            str(e)
        )

        raise HTTPException(
            status_code=500,
            detail=str(e)
        )

    finally:
        release_db(conn)

# ======================================================
# MARK ATTENDANCE (PERMANENT DESKTOP-ALIGNED VERSION)
# ======================================================

@app.post("/mark-attendance")
def mark_attendance(data: AttendanceRequest):

    conn = connect_db()
    cur = conn.cursor()

    try:
        # --------------------------------------------------
        # 1️⃣ Validate date
        # --------------------------------------------------
        class_date = datetime.strptime(data.date, "%Y-%m-%d").date()

        # 🔥 BLOCK ATTENDANCE ON HOLIDAYS
        if not is_working_day(class_date, data.department, data.semester):
            return {
                "status": "holiday",
                "message": "Attendance cannot be marked on holidays"
            }

        day_short = class_date.strftime("%a")

        section_value = (data.section or "").lower()

        # --------------------------------------------------
        # 1.5️⃣ PERMANENT SERVER-SIDE LOCK
        # --------------------------------------------------
        # Once attendance exists for this exact department,
        # semester, subject, section and date, it can never
        # be submitted/overwritten again from Flutter.
        cur.execute("""
            SELECT 1
            FROM attendance_daily a
            INNER JOIN students s ON s.sbrn = a.sbrn
            WHERE LOWER(TRIM(s.department)) = LOWER(TRIM(%s))
              AND LOWER(TRIM(a.semester))   = LOWER(TRIM(%s))
              AND LOWER(TRIM(a.subject_id)) = LOWER(TRIM(%s))
              AND a.class_date = %s
              AND LOWER(TRIM(a.section))    = LOWER(TRIM(%s))
            LIMIT 1
        """, (
            data.department,
            data.semester,
            data.subject,
            class_date,
            data.section
        ))

        if cur.fetchone():
            return {
                "status": "already_marked",
                "message": "Attendance already marked for this subject/date/section."
            }

        # --------------------------------------------------
        # 2️⃣ Verify timetable period exists
        # --------------------------------------------------
        if section_value == "all":
            # THEORY
            cur.execute("""
                SELECT 1
                FROM timetable_slots
                WHERE LOWER(TRIM(department)) = LOWER(TRIM(%s))
                  AND LOWER(TRIM(semester))   = LOWER(TRIM(%s))
                  AND LOWER(TRIM(subject_id)) = LOWER(TRIM(%s))
                  AND LOWER(TRIM(day))        = LOWER(TRIM(%s))
                LIMIT 1
            """, (
                data.department,
                data.semester,
                data.subject,
                day_short
            ))
        else:
            # PRACTICAL
            cur.execute("""
                SELECT 1
                FROM timetable_slots
                WHERE LOWER(TRIM(department)) = LOWER(TRIM(%s))
                  AND LOWER(TRIM(semester))   = LOWER(TRIM(%s))
                  AND LOWER(TRIM(section))    = LOWER(TRIM(%s))
                  AND LOWER(TRIM(subject_id)) = LOWER(TRIM(%s))
                  AND LOWER(TRIM(day))        = LOWER(TRIM(%s))
                LIMIT 1
            """, (
                data.department,
                data.semester,
                data.section,
                data.subject,
                day_short
            ))

        if not cur.fetchone():
            return {
                "status": "no_period",
                "message": "No period today"
            }

        # --------------------------------------------------
        # 3️⃣ Save attendance (COMPOSITE PRIMARY KEY SAFE)
        # --------------------------------------------------
        for rec in data.attendance:

            cur.execute("""
                INSERT INTO attendance_daily
                (sbrn, subject_id, subject, semester, section, class_date, attended)
                VALUES (%s,%s,%s,%s,%s,%s,%s)
                ON CONFLICT (sbrn, subject_id, semester, section, class_date)
                DO UPDATE SET
                    attended = EXCLUDED.attended,
                    last_updated = EXCLUDED.last_updated
                WHERE attendance_daily.last_updated < EXCLUDED.last_updated
            """, (
                rec.sbrn,
                data.subject,   # subject_id
                data.subject,   # subject (for readability)
                data.semester,
                data.section,
                data.date,
                1 if rec.present else 0
            ))

        conn.commit()

        try:
            loop = asyncio.get_running_loop()
            loop.create_task(broadcast_event("attendance_daily"))
        except RuntimeError:
            pass

    except Exception as e:
        conn.rollback()
        raise HTTPException(status_code=500, detail=str(e))

    finally:
        release_db(conn)

    return {"status": "saved"}

# ======================================================
# GET ATTENDANCE (ALIGNED WITH NEW STRUCTURE)
# ======================================================

@app.get("/attendance")
def get_attendance(department: str, semester: str, month: int, year: int, subject: str):

    conn = connect_db()
    cur = conn.cursor()

    try:
        cur.execute("""
            SELECT a.sbrn,
                   a.subject,
                   a.semester,
                   a.section,
                   a.class_date,
                   a.attended
            FROM attendance_daily a
            INNER JOIN students s ON a.sbrn = s.sbrn
            WHERE LOWER(TRIM(s.department)) = LOWER(TRIM(%s))
              AND LOWER(TRIM(a.semester)) = LOWER(TRIM(%s))
              AND EXTRACT(MONTH FROM a.class_date) = %s
              AND EXTRACT(YEAR FROM a.class_date) = %s
              AND LOWER(TRIM(a.subject_id)) = LOWER(TRIM(%s))
            ORDER BY a.class_date, a.sbrn
        """, (department, semester, month, year, subject))

        rows = cur.fetchall()

        return [
            {
                "sbrn": r[0],
                "subject": r[1],
                "subject_id": r[1],
                "semester": r[2],
                "section": r[3],
                "class_date": r[4].strftime("%Y-%m-%d"),
                "attended": int(r[5] or 0),
            }
            for r in rows
        ]

    finally:
        release_db(conn)



# ============================================================
# STUDENT SBRN MIGRATION — CLOUD POSTGRESQL
# ============================================================

@app.post("/students/migrate-sbrn")
def migrate_student_sbrn(payload: dict = Body(...)):

    old_sbrn = str(payload.get("old_sbrn") or "").strip()
    new_sbrn = str(payload.get("new_sbrn") or "").strip()

    if not old_sbrn or not new_sbrn:
        raise HTTPException(
            status_code=400,
            detail="Both old_sbrn and new_sbrn are required."
        )

    if old_sbrn == new_sbrn:
        raise HTTPException(
            status_code=400,
            detail="Old and new SBRN are identical."
        )

    conn = connect_db()
    cur = conn.cursor()

    try:
    
        # Serialize SBRN migration against generic sync.
        cur.execute(
            "SELECT pg_advisory_xact_lock(%s)",
            (738291640,)
        )    
    
    
    
        # ----------------------------------------------------
        # 1. Create migration history table
        # ----------------------------------------------------
        cur.execute("""
            CREATE TABLE IF NOT EXISTS student_sbrn_migrations (
                old_sbrn TEXT PRIMARY KEY,
                new_sbrn TEXT NOT NULL UNIQUE,
                migrated_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
            )
        """)

        # ----------------------------------------------------
        # 2. Idempotency protection
        # ----------------------------------------------------
        cur.execute("""
            SELECT new_sbrn
            FROM student_sbrn_migrations
            WHERE old_sbrn = %s
        """, (old_sbrn,))

        previous = cur.fetchone()

        if previous:
            if previous[0] == new_sbrn:
                conn.commit()
                return {
                    "status": "already_migrated",
                    "old_sbrn": old_sbrn,
                    "new_sbrn": new_sbrn
                }

            raise HTTPException(
                status_code=409,
                detail="This old SBRN was already migrated to a different SBRN."
            )

        cur.execute("""
            SELECT old_sbrn
            FROM student_sbrn_migrations
            WHERE new_sbrn = %s
        """, (new_sbrn,))

        if cur.fetchone():
            raise HTTPException(
                status_code=409,
                detail="This new SBRN is already used in migration history."
            )

        # ----------------------------------------------------
        # 3. Confirm student records
        # ----------------------------------------------------
        cur.execute("""
            SELECT 1 FROM students WHERE sbrn = %s
        """, (old_sbrn,))

        if not cur.fetchone():
            raise HTTPException(
                status_code=404,
                detail="Old SBRN student record was not found in cloud."
            )

        cur.execute("""
            SELECT 1 FROM students WHERE sbrn = %s
        """, (new_sbrn,))

        if cur.fetchone():
            raise HTTPException(
                status_code=409,
                detail="New SBRN already belongs to another student."
            )

        # ----------------------------------------------------
        # 4. Discover every public table containing sbrn
        # ----------------------------------------------------
        cur.execute("""
            SELECT table_name
            FROM information_schema.columns
            WHERE table_schema = 'public'
              AND LOWER(column_name) = 'sbrn'
              AND table_name <> 'student_sbrn_migrations'
            ORDER BY table_name
        """)

        tables = [row[0] for row in cur.fetchall()]

        if "students" not in tables:
            raise HTTPException(
                status_code=500,
                detail="Cloud students table was not discovered."
            )

        # ----------------------------------------------------
        # 5. Lock tables to prevent concurrent write conflicts
        # ----------------------------------------------------
        for table in tables:
            cur.execute(
                sql.SQL(
                    "LOCK TABLE {} IN SHARE ROW EXCLUSIVE MODE"
                ).format(
                    sql.Identifier("public", table)
                )
            )

        # ----------------------------------------------------
        # 6. Preflight unique-index conflicts
        # ----------------------------------------------------
        conflicts = []

        for table in tables:

            cur.execute("""
                SELECT
                    idx.relname,
                    BOOL_OR(i.indpred IS NOT NULL),
                    BOOL_OR(i.indexprs IS NOT NULL),
                    ARRAY_AGG(a.attname ORDER BY k.ord)
                FROM pg_index i
                JOIN pg_class tbl
                    ON tbl.oid = i.indrelid
                JOIN pg_namespace ns
                    ON ns.oid = tbl.relnamespace
                JOIN pg_class idx
                    ON idx.oid = i.indexrelid
                CROSS JOIN LATERAL
                    unnest(i.indkey) WITH ORDINALITY
                    AS k(attnum, ord)
                LEFT JOIN pg_attribute a
                    ON a.attrelid = tbl.oid
                   AND a.attnum = k.attnum
                WHERE ns.nspname = 'public'
                  AND tbl.relname = %s
                  AND i.indisunique
                  AND k.ord <= i.indnkeyatts
                GROUP BY idx.relname
                HAVING BOOL_OR(a.attname = 'sbrn')
            """, (table,))

            indexes = cur.fetchall()

            for index_name, is_partial, has_expression, columns in indexes:

                # Do not silently ignore unusual unique indexes.
                if is_partial or has_expression or not columns:
                    raise HTTPException(
                        status_code=409,
                        detail={
                            "message": "Unsupported unique index requires manual review.",
                            "table": table,
                            "index": index_name
                        }
                    )

                if any(column is None for column in columns):
                    raise HTTPException(
                        status_code=409,
                        detail={
                            "message": "Unique index contains an expression requiring manual review.",
                            "table": table,
                            "index": index_name
                        }
                    )

                other_columns = [
                    column for column in columns
                    if column.lower() != "sbrn"
                ]

                # For a unique index on sbrn alone, the students
                # target check above already detects the collision.
                if not other_columns:
                    continue

                conditions = [
                    sql.SQL("old.{} IS NOT DISTINCT FROM new.{}").format(
                        sql.Identifier(column),
                        sql.Identifier(column)
                    )
                    for column in other_columns
                ]

                query = sql.SQL("""
                    SELECT 1
                    FROM {} AS old
                    JOIN {} AS new
                      ON old.sbrn = %s
                     AND new.sbrn = %s
                     AND {}
                    LIMIT 1
                """).format(
                    sql.Identifier("public", table),
                    sql.Identifier("public", table),
                    sql.SQL(" AND ").join(conditions)
                )

                cur.execute(query, (old_sbrn, new_sbrn))

                if cur.fetchone():
                    conflicts.append({
                        "table": table,
                        "index": index_name,
                        "columns": columns
                    })

        if conflicts:
            raise HTTPException(
                status_code=409,
                detail={
                    "message": "Migration stopped. Unique-index conflicts found. No SBRN values were changed.",
                    "conflicts": conflicts
                }
            )

        # ----------------------------------------------------
        # 7. Update all SBRN-bearing tables
        #    Update students last.
        # ----------------------------------------------------
        ordered_tables = [
            table for table in tables
            if table != "students"
        ]

        ordered_tables.append("students")

        updated_counts = {}

        for table in ordered_tables:

            cur.execute(
                sql.SQL("""
                    UPDATE {}
                    SET sbrn = %s
                    WHERE sbrn = %s
                """).format(
                    sql.Identifier("public", table)
                ),
                (new_sbrn, old_sbrn)
            )

            updated_counts[table] = cur.rowcount

        # ----------------------------------------------------
        # 8. Record completed migration
        # ----------------------------------------------------
        cur.execute("""
            INSERT INTO student_sbrn_migrations
                (old_sbrn, new_sbrn)
            VALUES (%s, %s)
        """, (old_sbrn, new_sbrn))

        conn.commit()

        return {
            "status": "success",
            "old_sbrn": old_sbrn,
            "new_sbrn": new_sbrn,
            "updated_tables": updated_counts
        }

    except HTTPException:
        conn.rollback()
        raise

    except Exception as e:
        conn.rollback()
        print("Student SBRN cloud migration error:", str(e))

        raise HTTPException(
            status_code=500,
            detail="Cloud SBRN migration failed. Transaction rolled back."
        )

    finally:
        cur.close()
        release_db(conn)


@app.post("/sync/students")
def sync_students(records: list = Body(...)):

    if not records:
        return {"status": "no_data"}

    from datetime import datetime, timezone

    # ======================================================
    # SAFE TIMESTAMP NORMALIZER
    # ======================================================

    def normalize_timestamp(value, field_name, sbrn=None):

        # NULL
        if value is None:
            return None

        # Empty string / NULL-like values
        if isinstance(value, str):

            value = value.strip()

            if value == "":
                return None

            if value.upper() in (
                "NULL",
                "NONE",
                "NAN",
            ):
                return None

        # Already datetime
        if isinstance(value, datetime):
            return value

        # Convert string
        try:

            value = str(value).strip()

            # ISO format
            if "T" in value:

                value = value.replace("Z", "+00:00")

                return datetime.fromisoformat(value)

            # Normal PostgreSQL/SQLite formats
            formats = [
                "%Y-%m-%d %H:%M:%S",
                "%Y-%m-%d %H:%M",
                "%Y-%m-%d",
                "%d-%m-%Y %H:%M:%S",
                "%d-%m-%Y %H:%M",
                "%d-%m-%Y",
            ]

            for fmt in formats:

                try:
                    return datetime.strptime(value, fmt)

                except ValueError:
                    continue

        except Exception:
            pass

        print(
            f"⚠ Invalid {field_name} "
            f"for SBRN {sbrn}: {value!r} → NULL"
        )

        return None

    # ======================================================
    # NORMALIZE ALL STUDENTS
    # ======================================================

    normalized = []

    for r in records:

        if not isinstance(r, dict):
            continue

        # --------------------------------------------------
        # SBRN
        # --------------------------------------------------

        sbrn = r.get("sbrn")

        if sbrn is None:
            continue

        sbrn = str(sbrn).strip()

        if not sbrn:
            continue

        # --------------------------------------------------
        # VERSION
        # --------------------------------------------------

        try:
            version = int(r.get("version") or 1)

        except Exception:
            version = 1

        # --------------------------------------------------
        # SESSION YEAR
        # --------------------------------------------------

        session_year = r.get("session_year")

        if (
            session_year is None
            or str(session_year).strip() == ""
        ):

            try:

                if len(sbrn) >= 2:

                    year_prefix = int(sbrn[:2])

                    session_year = str(
                        2000 + year_prefix
                    )

            except Exception:

                session_year = None

        # --------------------------------------------------
        # ACADEMIC STATUS
        # --------------------------------------------------

        academic_status = r.get(
            "academic_status"
        )

        if (
            academic_status is None
            or str(academic_status).strip() == ""
        ):

            academic_status = "ACTIVE"

        else:

            academic_status = (
                str(academic_status)
                .strip()
                .upper()
                .replace(" ", "_")
            )

        # --------------------------------------------------
        # SAFE INTEGER FIELDS
        # --------------------------------------------------

        try:
            is_deleted = int(
                r.get("is_deleted") or 0
            )
        except Exception:
            is_deleted = 0

        try:
            status_locked = int(
                r.get("status_locked") or 0
            )
        except Exception:
            status_locked = 0

        try:
            status_priority = int(
                r.get("status_priority") or 0
            )
        except Exception:
            status_priority = 0

        # --------------------------------------------------
        # TIMESTAMP FIELDS
        # --------------------------------------------------

        last_updated = normalize_timestamp(
            r.get("last_updated"),
            "last_updated",
            sbrn
        )

        deleted_at = normalize_timestamp(
            r.get("deleted_at"),
            "deleted_at",
            sbrn
        )

        # last_updated MUST have a value
        if last_updated is None:
            last_updated = datetime.now()

        # --------------------------------------------------
        # BUILD RECORD
        # --------------------------------------------------

        normalized.append({

            "sbrn": sbrn,

            "sync_id": r.get("sync_id"),

            "name": r.get("name"),

            "semester": r.get("semester"),

            "section": r.get("section"),

            "student_group": r.get("student_group"),

            "department": r.get("department"),

            "session_year": session_year,

            "mobile_no": r.get("mobile_no"),

            "father_name": r.get("father_name"),

            "district": r.get("district"),

            "photo": r.get("photo"),

            "dob": r.get("dob"),

            "address": r.get("address"),

            "state": r.get("state"),

            "pincode": r.get("pincode"),

            "gender": r.get("gender"),

            "sr_no": r.get("sr_no"),

            "course": r.get("course"),

            "batch": r.get("batch"),

            "admission_date": r.get("admission_date"),

            "year_semester": r.get("year_semester"),

            "academic_status": academic_status,

            "last_updated": last_updated,

            "version": version,

            "is_deleted": is_deleted,

            "deleted_at": deleted_at,

            "status_locked": status_locked,

            "status_priority": status_priority,
        })

    # ======================================================
    # VALIDATION
    # ======================================================

    if not normalized:

        return {
            "status": "no_valid_records"
        }

    print(
        f"👨‍🎓 Student records normalized: "
        f"{len(normalized)}"
    )

    # ======================================================
    # DATABASE
    # ======================================================

    conn = connect_db()
    cur = conn.cursor()

    try:


        # ==================================================
        # 🔒 PREVENT OLD SBRN FROM BEING UPLOADED
        # AFTER AN SBRN MIGRATION
        # ==================================================

        cur.execute("""
            SELECT EXISTS (
                SELECT 1
                FROM information_schema.tables
                WHERE table_schema = 'public'
                  AND table_name = 'student_sbrn_migrations'
            )
        """)

        migration_table_exists = cur.fetchone()[0]

        if migration_table_exists:

            cur.execute("""
                SELECT old_sbrn
                FROM student_sbrn_migrations
            """)

            migrated_old_sbrns = {
                str(row[0]).strip()
                for row in cur.fetchall()
                if row[0] is not None
            }

            before_count = len(normalized)

            normalized = [
                r for r in normalized
                if r["sbrn"] not in migrated_old_sbrns
            ]

            skipped_old = before_count - len(normalized)

            if skipped_old:
                print(
                    f"🔒 Blocked {skipped_old} "
                    f"records with migrated old SBRNs."
                )

        if not normalized:

            release_db(conn)

            return {
                "status": "up_to_date",
                "rows_processed": 0,
                "message": "All records were blocked because their SBRNs have already been migrated."
            }

        # ==================================================
        # EXISTING VERSIONS
        # ==================================================

        sbrns = list({
            r["sbrn"]
            for r in normalized
        })

        placeholders = ",".join(
            ["%s"] * len(sbrns)
        )

        cur.execute(
            f"""
            SELECT
                sbrn,
                version
            FROM students
            WHERE sbrn IN ({placeholders})
            """,
            sbrns
        )

        existing_versions = {
            row[0]: (row[1] or 0)
            for row in cur.fetchall()
        }

        # ==================================================
        # FILTER RECORDS
        # ==================================================

        filtered = []

        for r in normalized:

            cloud_version = (
                existing_versions.get(
                    r["sbrn"],
                    0
                )
                or 0
            )

            local_version = (
                r.get("version")
                or 1
            )

            try:

                # Allow equal version.
                # This is important for CSV re-import
                # where section/name/etc. changed.

                if int(local_version) >= int(
                    cloud_version
                ):

                    filtered.append(r)

            except Exception:

                filtered.append(r)

        if not filtered:

            release_db(conn)

            print(
                f"⚡ Students skipped: "
                f"{len(normalized)}"
            )

            return {
                "status": "up_to_date"
            }

        print(
            f"📦 Students to UPSERT: "
            f"{len(filtered)}"
        )

        # ==================================================
        # UPSERT
        # ==================================================

        query = """

        INSERT INTO students
        (
            sbrn,
            sync_id,
            name,
            semester,
            section,
            student_group,
            department,

            session_year,
            mobile_no,
            father_name,
            district,
            photo,

            dob,
            address,
            state,
            pincode,
            gender,
            sr_no,

            course,
            batch,
            admission_date,
            year_semester,
            academic_status,

            last_updated,
            version,
            is_deleted,
            deleted_at,

            status_locked,
            status_priority
        )

        VALUES
        (
            %(sbrn)s,
            %(sync_id)s,
            %(name)s,
            %(semester)s,
            %(section)s,
            %(student_group)s,
            %(department)s,

            %(session_year)s,
            %(mobile_no)s,
            %(father_name)s,
            %(district)s,
            %(photo)s,

            %(dob)s,
            %(address)s,
            %(state)s,
            %(pincode)s,
            %(gender)s,
            %(sr_no)s,

            %(course)s,
            %(batch)s,
            %(admission_date)s,
            %(year_semester)s,
            %(academic_status)s,

            %(last_updated)s,
            %(version)s,
            %(is_deleted)s,
            %(deleted_at)s,

            %(status_locked)s,
            %(status_priority)s
        )

        ON CONFLICT (sbrn)

        DO UPDATE SET

            sync_id =
                EXCLUDED.sync_id,

            name =
                EXCLUDED.name,

            semester =
                EXCLUDED.semester,

            section =
                EXCLUDED.section,
            
            student_group =
                EXCLUDED.student_group,

            department =
                EXCLUDED.department,

            session_year =
                EXCLUDED.session_year,

            mobile_no =
                EXCLUDED.mobile_no,

            father_name =
                EXCLUDED.father_name,

            district =
                EXCLUDED.district,

            photo =
                EXCLUDED.photo,

            dob =
                EXCLUDED.dob,

            address =
                EXCLUDED.address,

            state =
                EXCLUDED.state,

            pincode =
                EXCLUDED.pincode,

            gender =
                EXCLUDED.gender,

            sr_no =
                EXCLUDED.sr_no,

            course =
                EXCLUDED.course,

            batch =
                EXCLUDED.batch,

            admission_date =
                EXCLUDED.admission_date,

            year_semester =
                EXCLUDED.year_semester,

            academic_status =
                CASE
                    WHEN students.status_locked = 1
                    THEN students.academic_status
                    ELSE EXCLUDED.academic_status
                END,

            last_updated =
                EXCLUDED.last_updated,

            version =
                EXCLUDED.version,

            is_deleted =
                EXCLUDED.is_deleted,

            deleted_at =
                EXCLUDED.deleted_at,

            status_priority =
                EXCLUDED.status_priority

        WHERE
            students.version <= EXCLUDED.version

            OR

            COALESCE(
                students.status_priority,
                0
            )
            <
            COALESCE(
                EXCLUDED.status_priority,
                0
            );

        """

        # ==================================================
        # EXECUTE
        # ==================================================

        print(
            "🚀 Executing student UPSERT..."
        )

        execute_batch(
            cur,
            query,
            filtered
        )

        conn.commit()

        print(
            f"✅ PostgreSQL updated successfully "
            f"({len(filtered)} students)"
        )

        # ==================================================
        # REALTIME BROADCAST
        # ==================================================

        try:

            loop = asyncio.get_running_loop()

            loop.create_task(
                broadcast_event(
                    "students"
                )
            )

        except RuntimeError:
            pass

    except Exception as e:

        conn.rollback()

        print(
            "❌ STUDENT POSTGRESQL SYNC FAILED:"
        )

        print(
            "❌ ERROR:",
            str(e)
        )

        # Print useful debugging information
        import traceback

        traceback.print_exc()

        release_db(conn)

        raise HTTPException(
            status_code=500,
            detail=str(e)
        )

    release_db(conn)

    # ======================================================
    # SUCCESS RESPONSE
    # ======================================================

    return {
        "status": "success",
        "rows_processed": len(filtered)
    }



# ======================================================
# 🔥 INCREMENTAL STUDENT SYNC (CLOUD → DESKTOP SAFE)
# ======================================================

@app.get("/sync/students")
def sync_students_from_cloud(
    since: Optional[str] = Query(default=None)
):

    conn = connect_db()
    cur = conn.cursor()

    try:

        # --------------------------------------------------
        # 🔒 Validate timestamp safely
        # --------------------------------------------------
        params = ()

        base_query = """
            SELECT
                sbrn,
                name,
                semester,
                section,
                department,
                session_year,

                mobile_no,
                father_name,
                district,
                photo,

                dob,
                address,
                state,
                pincode,
                gender,
                sr_no,

                course,
                batch,
                admission_date,
                year_semester,
                academic_status,

                last_updated,
                version,
                is_deleted,
                deleted_at
            FROM students
        """

        if since:
            try:
                parsed_since = datetime.fromisoformat(since)
            except Exception:
                raise HTTPException(
                    status_code=400,
                    detail="Invalid 'since' timestamp format. Use ISO format."
                )

            base_query += " WHERE last_updated > %s"
            params = (parsed_since,)

        base_query += " ORDER BY last_updated ASC"

        cur.execute(base_query, params)
        rows = cur.fetchall()

    except Exception as e:
        release_db(conn)
        raise HTTPException(status_code=500, detail=str(e))

    release_db(conn)

    # --------------------------------------------------
    # 🔥 Build JSON Response Safely
    # --------------------------------------------------

    records = []
    latest_sync = None

    for r in rows:

        last_updated_val = r[21]
        deleted_at_val = r[24]

        if last_updated_val:
            latest_sync = last_updated_val.isoformat()

        records.append({
            "sbrn": r[0],
            "name": r[1],
            "semester": r[2],
            "section": r[3],
            "department": r[4],
            "session_year": r[5],

            "mobile_no": r[6],
            "father_name": r[7],
            "district": r[8],
            "photo": r[9],

            "dob": r[10],
            "address": r[11],
            "state": r[12],
            "pincode": r[13],
            "gender": r[14],
            "sr_no": r[15],

            "course": r[16],
            "batch": r[17],
            "admission_date": r[18],
            "year_semester": r[19],
            "academic_status": r[20],

            "last_updated": last_updated_val.isoformat() if last_updated_val else None,
            "version": r[22],
            "is_deleted": r[23],
            "deleted_at": deleted_at_val.isoformat() if deleted_at_val else None,
        })

    return {
        "status": "success",
        "count": len(records),
        "latest_sync": latest_sync,
        "records": records
    }

# ======================================================
# UNIVERSAL SYNC UPLOAD (AUTO PRIMARY KEY DETECTION)
# ======================================================
@app.post("/sync-generic/{table_name}")
def universal_sync_upload(
    table_name: str,
    records: list = Body(...)
):

    allowed_tables = get_sync_tables()

    if table_name not in allowed_tables:
        raise HTTPException(
            status_code=400,
            detail="Invalid table"
        )

    if not records:
        return {
            "status": "no_data",
            "rows": 0
        }

    # ======================================================
    # DEBUG
    # ======================================================

    print("\n" + "=" * 80)
    print("🌐 SYNC REQUEST RECEIVED")
    print(f"📦 Table   : {table_name}")
    print(f"📄 Records : {len(records)}")

    if table_name == "students":

        print("\n📚 Student Payload:")

        for r in records:

            print(
                f"   SBRN={r.get('sbrn')} | "
                f"Semester={r.get('semester')} | "
                f"Version={r.get('version')} | "
                f"Sync={r.get('sync_pending')} | "
                f"Status={r.get('academic_status')}"
            )

    elif table_name in (
        "exam_marks",
        "result_subjects",
        "results_semester"
    ):

        print("\n📚 Result Payload:")

        for r in records:

            print(
                f"   SBRN={r.get('sbrn')} | "
                f"Subject={r.get('subject_id')} | "
                f"Marks={r.get('marks')} | "
                f"Max={r.get('max_marks')} | "
                f"Version={r.get('version')} | "
                f"Sync={r.get('sync_pending')}"
            )

    print("=" * 80)

    conn = connect_db()
    cur = conn.cursor()

    try:


        # ==================================================
        # SBRN MIGRATION PROTECTION
        # Reject stale records after an SBRN migration.
        # The same advisory lock must also be acquired by
        # /students/migrate-sbrn.
        # ==================================================

        # Serialize generic sync against SBRN migrations.
        cur.execute(
            "SELECT pg_advisory_xact_lock(%s)",
            (738291640,)
        )

        incoming_old_sbrns = sorted({
            str(row.get("sbrn")).strip()
            for row in records
            if isinstance(row, dict)
            and row.get("sbrn") is not None
            and str(row.get("sbrn")).strip()
        })

        if incoming_old_sbrns:

            # Check whether the migration history table exists.
            cur.execute("""
                SELECT to_regclass(
                    'public.student_sbrn_migrations'
                )
            """)

            migration_table_exists = (
                cur.fetchone()[0] is not None
            )

            if migration_table_exists:

                cur.execute("""
                    SELECT old_sbrn, new_sbrn
                    FROM student_sbrn_migrations
                    WHERE old_sbrn = ANY(%s)
                """, (incoming_old_sbrns,))

                stale_migrations = cur.fetchall()

                if stale_migrations:

                    stale_details = [
                        {
                            "old_sbrn": old_sbrn,
                            "new_sbrn": new_sbrn
                        }
                        for old_sbrn, new_sbrn
                        in stale_migrations
                    ]

                    raise HTTPException(
                        status_code=409,
                        detail={
                            "error": "STALE_SBRN_RECORD",
                            "message": (
                                "Generic sync rejected because "
                                "the incoming record contains an "
                                "SBRN that has already been migrated."
                            ),
                            "migrations": stale_details,
                            "action": (
                                "Refresh the local record using "
                                "the new SBRN before retrying sync."
                            )
                        }
                    )



        # ==================================================
        # STUDENT STATUS PROTECTION
        # ==================================================

        if table_name == "students":

            for row in records:

                sbrn = row.get("sbrn")

                if not sbrn:
                    continue

                cur.execute("""
                    SELECT academic_status
                    FROM students
                    WHERE sbrn=%s
                """, (sbrn,))

                existing = cur.fetchone()

                existing_status = (
                    existing[0]
                    if existing and existing[0]
                    else ""
                ).upper()

                incoming_status = (
                    row.get("academic_status")
                    or ""
                ).upper()

                if existing_status == "STRUCK_OFF":

                    row["academic_status"] = (
                        "ACTIVE"
                        if incoming_status == "ACTIVE"
                        else "STRUCK_OFF"
                    )

                elif incoming_status == "STRUCK_OFF":

                    row["academic_status"] = "STRUCK_OFF"

                elif not incoming_status:

                    row["academic_status"] = (
                        existing_status
                        if existing
                        else "REGULAR"
                    )

                else:

                    row["academic_status"] = incoming_status

        # ==================================================
        # DETECT TABLE COLUMNS
        # ==================================================

        cur.execute("""
            SELECT column_name
            FROM information_schema.columns
            WHERE table_schema = 'public'
              AND table_name = %s
        """, (table_name,))

        valid_columns = {
            r[0]
            for r in cur.fetchall()
        }

        if not valid_columns:

            raise HTTPException(
                status_code=400,
                detail=f"Table '{table_name}' not found."
            )

        print(
            f"🧱 PostgreSQL columns detected: "
            f"{sorted(valid_columns)}"
        )

        # ==================================================
        # DETECT PRIMARY KEY
        # ==================================================

        cur.execute("""
            SELECT a.attname
            FROM pg_index i
            JOIN pg_attribute a
                 ON a.attrelid = i.indrelid
                AND a.attnum = ANY(i.indkey)
            WHERE i.indrelid = %s::regclass
              AND i.indisprimary
            ORDER BY array_position(i.indkey, a.attnum)
        """, (table_name,))

        pk_columns = [
            r[0]
            for r in cur.fetchall()
        ]

        if not pk_columns:

            raise HTTPException(
                status_code=400,
                detail=f"No primary key for {table_name}"
            )

        # ==================================================
        # SPECIAL CONFLICT KEY
        # ==================================================
        #
        # attendance_transfer_in:
        #
        # PostgreSQL primary key:
        #     id
        #
        # Logical unique key:
        #     sbrn + semester + subject
        #
        # The client removes the local SQLite id before
        # uploading. Therefore ON CONFLICT(id) cannot
        # detect an existing Transfer-In attendance row.
        #
        # PostgreSQL already has:
        #
        #     UNIQUE(sbrn, semester, subject)
        #
        # so Transfer-In must use that constraint.
        # ==================================================

        if table_name == "attendance_transfer_in":

            conflict_key = (
                "(sbrn,semester,subject)"
            )

        else:

            conflict_key = (
                "(" +
                ",".join(pk_columns) +
                ")"
            )

        print(
            f"🔑 Primary Key: {pk_columns}"
        )

        print(
            f"🔐 Conflict Key: {conflict_key}"
        )

        # ==================================================
        # COLLECT VALID COLUMNS
        # ==================================================

        all_columns = set()

        for rec in records:

            for col in rec.keys():

                if col in valid_columns:

                    all_columns.add(col)

        # ==================================================
        # STUDENTS STATUS
        # ==================================================

        if table_name == "students":

            if "academic_status" in valid_columns:

                all_columns.add(
                    "academic_status"
                )

        # ==================================================
        # 🔥 CRITICAL CLOUD SYNC FIX
        # ==================================================
        #
        # LOCAL:
        #
        # sync_pending = 1
        #
        # means:
        # "this row needs to be uploaded"
        #
        # CLOUD:
        #
        # sync_pending = 0
        #
        # means:
        # "this row has already been received"
        #
        # Therefore NEVER copy the local pending
        # state into PostgreSQL.
        #
        # ==================================================

        if "sync_pending" in valid_columns:

            all_columns.add(
                "sync_pending"
            )

            for rec in records:

                original_sync_state = (
                    rec.get("sync_pending")
                )

                # ------------------------------------------
                # FORCE CLOUD STATE TO 0
                # ------------------------------------------

                rec["sync_pending"] = 0

                print(
                    f"☁ Cloud sync state: "
                    f"{original_sync_state} → 0"
                )

        # ==================================================
        # 🔥 CANONICAL CLOUD TIMESTAMP
        # ==================================================
        #
        # PostgreSQL is the authority for synchronization time.
        #
        # NEVER trust SQLite/client last_updated for cloud
        # delta ordering.
        #
        # Every accepted record receives the PostgreSQL
        # server timestamp.
        # ==================================================

        if "last_updated" in valid_columns:

            cur.execute("""
                SELECT CURRENT_TIMESTAMP
            """)

            server_time_row = cur.fetchone()

            if server_time_row is None:

                raise RuntimeError(
                    "❌ PostgreSQL could not obtain CURRENT_TIMESTAMP"
                )

            server_now = server_time_row[0]

            for rec in records:

                # --------------------------------------------------
                # ALWAYS overwrite client timestamp
                # --------------------------------------------------

                rec["last_updated"] = server_now

                print(
                    f"☁ Canonical cloud timestamp: "
                    f"{server_now}"
                )

        # ==================================================
        # FINAL COLUMN LIST
        # ==================================================

        columns = sorted(all_columns)

        if not columns:

            raise HTTPException(
                status_code=400,
                detail="No valid columns supplied."
            )

        print(
            f"📋 UPSERT Columns: {columns}"
        )

        # ==================================================
        # BUILD SQL
        # ==================================================

        cols = ",".join(
            f'"{c}"'
            for c in columns
        )

        vals = ",".join(
            f"%({c})s"
            for c in columns
        )

        # ==================================================
        # UPDATE COLUMNS
        # ==================================================

        update_columns = [
            c
            for c in columns
            if c not in pk_columns
        ]

        if update_columns:

            update_cols = ",\n".join(
                f'"{c}" = EXCLUDED."{c}"'
                for c in update_columns
            )

            query = f"""
                INSERT INTO "{table_name}"
                ({cols})
                VALUES ({vals})

                ON CONFLICT {conflict_key}

                DO UPDATE SET
                    {update_cols}
            """

        else:

            # ==================================================
            # PRIMARY KEY ONLY TABLE
            # ==================================================

            query = f"""
                INSERT INTO "{table_name}"
                ({cols})
                VALUES ({vals})

                ON CONFLICT {conflict_key}

                DO NOTHING
            """

        # ==================================================
        # ENSURE ALL KEYS EXIST
        # ==================================================

        for rec in records:

            for col in columns:

                if col not in rec:

                    rec[col] = None

        # ==================================================
        # FINAL DEBUG
        # ==================================================

        print("\n" + "-" * 80)
        print("🚀 EXECUTING POSTGRESQL UPSERT")
        print(f"📦 Table       : {table_name}")
        print(f"🔑 Primary Key : {pk_columns}")
        print(f"📋 Columns     : {columns}")
        print(f"🔐 Conflict Key: {conflict_key}")

        if "sync_pending" in columns:

            print(
                "☁ Cloud sync_pending values:",
                [
                    r.get("sync_pending")
                    for r in records
                ]
            )

        print("-" * 80)

        # ==================================================
        # TIMETABLE FOREIGN-KEY PROTECTION
        # ==================================================
        #
        # Generic sync can also receive timetable_slots.  Ensure the
        # referenced subject-master rows exist before PostgreSQL checks
        # the timetable foreign key.
        # ==================================================

        if table_name == "timetable_slots":
            ensure_subjects_for_timetable_records(
                cur,
                records
            )

        # ==================================================
        # EXECUTE
        # ==================================================

        execute_batch(
            cur,
            query,
            records
        )

        conn.commit()

        print(
            f"✅ PostgreSQL updated successfully "
            f"({len(records)} rows)"
        )

        # ==================================================
        # VERIFY EXAM MARKS
        # ==================================================

        if table_name == "exam_marks":

            print(
                "\n🔍 VERIFYING exam_marks IN CLOUD"
            )

            for row in records:

                sbrn = row.get("sbrn")
                semester = row.get("semester")
                exam_type = row.get("exam_type")
                subject_id = row.get("subject_id")

                if not sbrn:
                    continue

                cur.execute("""
                    SELECT
                        id,
                        sbrn,
                        semester,
                        exam_type,
                        subject_id,
                        marks,
                        max_marks,
                        version,
                        sync_pending,
                        last_updated
                    FROM exam_marks
                    WHERE sbrn=%s
                      AND semester=%s
                      AND exam_type=%s
                      AND subject_id=%s
                """, (
                    sbrn,
                    semester,
                    exam_type,
                    subject_id
                ))

                verify = cur.fetchone()

                print(
                    "☁ CLOUD exam_marks:",
                    verify
                )

        # ==================================================
        # VERIFY RESULT SUBJECTS
        # ==================================================

        elif table_name == "result_subjects":

            print(
                "\n🔍 VERIFYING result_subjects IN CLOUD"
            )

            for row in records:

                sbrn = row.get("sbrn")
                semester = row.get("semester")
                subject_id = row.get("subject_id")

                if not sbrn:
                    continue

                cur.execute("""
                    SELECT *
                    FROM result_subjects
                    WHERE sbrn=%s
                      AND semester=%s
                      AND subject_id=%s
                """, (
                    sbrn,
                    semester,
                    subject_id
                ))

                verify = cur.fetchone()

                print(
                    "☁ CLOUD result_subjects:",
                    verify
                )

        # ==================================================
        # VERIFY STUDENTS
        # ==================================================

        elif table_name == "students":

            print(
                "\n🔍 VERIFYING students IN CLOUD"
            )

            for row in records:

                sbrn = row.get("sbrn")

                if not sbrn:
                    continue

                cur.execute("""
                    SELECT
                        sbrn,
                        semester,
                        version,
                        academic_status,
                        sync_pending,
                        last_updated
                    FROM students
                    WHERE sbrn=%s
                """, (sbrn,))

                verify = cur.fetchone()

                print(
                    "☁ CLOUD students:",
                    verify
                )

        # ==================================================
        # VERIFY TRANSFER-IN ATTENDANCE
        # ==================================================

        elif table_name == "attendance_transfer_in":

            print(
                "\n🔍 VERIFYING attendance_transfer_in IN CLOUD"
            )

            for row in records:

                sbrn = row.get("sbrn")
                semester = row.get("semester")
                subject = row.get("subject")

                if not sbrn:
                    continue

                cur.execute("""
                    SELECT
                        id,
                        sbrn,
                        semester,
                        subject,
                        previous_institution,
                        total_delivered,
                        total_attended,
                        remarks,
                        version,
                        sync_pending,
                        last_updated
                    FROM attendance_transfer_in
                    WHERE sbrn=%s
                      AND semester=%s
                      AND subject=%s
                """, (
                    sbrn,
                    semester,
                    subject
                ))

                verify = cur.fetchone()

                print(
                    "☁ CLOUD attendance_transfer_in:",
                    verify
                )

        # ==================================================
        # BROADCAST
        # ==================================================

        try:

            loop = asyncio.get_running_loop()

            loop.create_task(
                broadcast_event(
                    table_name
                )
            )

        except RuntimeError:

            pass

    # ======================================================
    # ERROR HANDLING
    # ======================================================

    except HTTPException:

        conn.rollback()

        release_db(conn)

        raise

    except Exception as e:

        conn.rollback()

        print("\n" + "=" * 80)
        print("❌ SYNC ERROR")
        print(f"📦 Table: {table_name}")
        print(f"❌ Error: {e}")
        print("=" * 80)

        release_db(conn)

        raise HTTPException(
            status_code=500,
            detail=str(e)
        )

    # ======================================================
    # RELEASE CONNECTION
    # ======================================================

    release_db(conn)

    print(
        f"✅ Sync Completed → {table_name}"
    )

    print("=" * 80 + "\n")

    return {
        "status": "success",
        "table": table_name,
        "rows": len(records)
    }
# ======================================================
# FACULTY SUBJECT MAP - DEDICATED CLOUD SYNC
# ======================================================

@app.post("/sync/faculty_subject_map")
def sync_faculty_subject_map(
    records: list = Body(...)
):
    """
    Dedicated Local → Cloud synchronization endpoint
    for faculty_subject_map.

    faculty_subject_map.assignment is mapping-level
    data and must be written directly to PostgreSQL.
    """

    if not records:
        return {
            "status": "no_data",
            "rows": 0
        }

    print("\n" + "=" * 80)
    print("🌐 FACULTY SUBJECT MAP SYNC REQUEST")
    print(f"📦 Records received: {len(records)}")

    # --------------------------------------------------
    # DEBUG THE EXACT ASSIGNMENT RECEIVED FROM LOCAL
    # --------------------------------------------------

    for r in records:

        print(
            "   FSM → "
            f"Faculty={r.get('faculty_id')} | "
            f"Subject={r.get('subject_id')} | "
            f"Department={r.get('department')} | "
            f"Semester={r.get('semester')} | "
            f"Section={r.get('section')} | "
            f"Assignment={r.get('assignment')}"
        )

    print("=" * 80)

    # --------------------------------------------------
    # USE THE SAME UNIVERSAL UPSERT ENGINE
    # --------------------------------------------------

    result = universal_sync_upload(
        table_name="faculty_subject_map",
        records=records
    )

    print(
        "✅ FACULTY SUBJECT MAP CLOUD SYNC COMPLETED"
    )

    return result



# ============================================================
# ACTIVITY ATTENDANCE — DEDICATED CLOUD SYNC
# ============================================================

@app.get("/sync/activity_attendance")
def get_activity_attendance():
    """
    Cloud → Local

    Returns all activity_attendance records from PostgreSQL.
    """

    conn = connect_db()

    try:

        cur = conn.cursor()

        cur.execute("""
            SELECT
                id,
                sbrn,
                activity_type,
                activity_name,
                date,
                weightage,
                weight_theory,
                weight_practical,
                semester,
                section,
                session_year,
                department,
                last_updated,
                version,
                sync_pending
            FROM activity_attendance
            ORDER BY
                date,
                activity_type,
                semester,
                session_year,
                sbrn
        """)

        rows = cur.fetchall()

        records = []

        for row in rows:

            records.append({
                "id": row[0],
                "sbrn": row[1],
                "activity_type": row[2],
                "activity_name": row[3],

                "date": (
                    row[4].isoformat()
                    if row[4] is not None
                    else None
                ),

                "weightage": row[5],
                "weight_theory": row[6],
                "weight_practical": row[7],

                "semester": row[8],
                "section": row[9],
                "session_year": row[10],
                "department": row[11],

                "last_updated": (
                    row[12].isoformat()
                    if row[12] is not None
                    else None
                ),

                "version": row[13],
                "sync_pending": row[14],
            })

        return {
            "status": "success",
            "table": "activity_attendance",
            "count": len(records),
            "records": records
        }

    except Exception as e:

        print(
            "❌ Activity attendance cloud GET error:",
            e
        )

        raise HTTPException(
            status_code=500,
            detail=str(e)
        )

    finally:

        release_db(conn)


# ============================================================
# ACTIVITY ATTENDANCE — LOCAL → CLOUD
# ============================================================

@app.post("/sync/activity_attendance")
def sync_activity_attendance(records: list):
    """
    Local → Cloud

    Safely UPSERT activity attendance using the logical
    activity identity rather than SQLite/PostgreSQL IDs.
    """

    if not isinstance(records, list):

        raise HTTPException(
            status_code=400,
            detail="Payload must be a list."
        )

    if not records:

        return {
            "status": "success",
            "table": "activity_attendance",
            "rows_processed": 0
        }

    conn = connect_db()

    try:

        cur = conn.cursor()

        processed = 0

        for rec in records:

            if not isinstance(rec, dict):
                continue

            sbrn = str(
                rec.get("sbrn", "")
            ).strip()

            activity_type = str(
                rec.get("activity_type", "")
            ).strip()

            semester = str(
                rec.get("semester", "")
            ).strip()

            session_year = str(
                rec.get("session_year", "")
            ).strip()

            activity_date = rec.get("date")

            if not (
                sbrn
                and activity_type
                and semester
                and session_year
                and activity_date
            ):
                print(
                    "⚠ Skipping incomplete activity record:",
                    rec
                )
                continue

            cur.execute("""
                INSERT INTO activity_attendance (
                    sbrn,
                    activity_type,
                    activity_name,
                    date,
                    weightage,
                    weight_theory,
                    weight_practical,
                    semester,
                    section,
                    session_year,
                    department,
                    last_updated,
                    version,
                    sync_pending
                )
                VALUES (
                    %s, %s, %s, %s, %s, %s, %s,
                    %s, %s, %s, %s, %s, %s, 0
                )

                ON CONFLICT (
                    sbrn,
                    activity_type,
                    semester,
                    session_year,
                    date
                )

                DO UPDATE SET

                    activity_name =
                        EXCLUDED.activity_name,

                    weightage =
                        EXCLUDED.weightage,

                    weight_theory =
                        EXCLUDED.weight_theory,

                    weight_practical =
                        EXCLUDED.weight_practical,

                    section =
                        EXCLUDED.section,

                    department =
                        EXCLUDED.department,

                    last_updated =
                        EXCLUDED.last_updated,

                    version =
                        GREATEST(
                            activity_attendance.version,
                            EXCLUDED.version
                        ),

                    sync_pending = 0
            """, (
                sbrn,

                activity_type,

                rec.get("activity_name"),

                activity_date,

                rec.get("weightage", 1),

                rec.get("weight_theory", 0),

                rec.get("weight_practical", 0),

                semester,

                rec.get("section"),

                session_year,

                rec.get("department"),

                rec.get("last_updated"),

                rec.get("version", 1),
            ))

            processed += 1

        conn.commit()

        print(
            f"☁ Activity attendance accepted → "
            f"{processed} rows"
        )

        return {
            "status": "success",
            "table": "activity_attendance",
            "rows_processed": processed
        }

    except Exception as e:

        conn.rollback()

        print(
            "❌ Activity attendance cloud POST error:",
            e
        )

        raise HTTPException(
            status_code=500,
            detail=str(e)
        )

    finally:

        release_db(conn)



# ============================================================
# ACTIVITY ATTENDANCE — CLOUD DELETE
# ============================================================

@app.delete("/sync/activity_attendance")
def delete_activity_attendance(records: list = Body(...)):
    """
    Local → Cloud DELETE

    Deletes specific activity attendance records using the
    logical identity rather than database IDs.
    """

    if not isinstance(records, list):

        raise HTTPException(
            status_code=400,
            detail="Payload must be a list."
        )

    if not records:

        return {
            "status": "success",
            "table": "activity_attendance",
            "rows_deleted": 0
        }

    conn = connect_db()

    try:

        cur = conn.cursor()

        deleted = 0

        for rec in records:

            if not isinstance(rec, dict):
                continue

            sbrn = str(
                rec.get("sbrn", "")
            ).strip()

            activity_type = str(
                rec.get("activity_type", "")
            ).strip()

            semester = str(
                rec.get("semester", "")
            ).strip()

            session_year = str(
                rec.get("session_year", "")
            ).strip()

            activity_date = rec.get("date")

            if not (
                sbrn
                and activity_type
                and semester
                and session_year
                and activity_date
            ):
                continue

            cur.execute("""
                DELETE FROM activity_attendance
                WHERE
                    sbrn = %s
                    AND activity_type = %s
                    AND semester = %s
                    AND session_year = %s
                    AND date = %s
            """, (
                sbrn,
                activity_type,
                semester,
                session_year,
                activity_date
            ))

            deleted += cur.rowcount

        conn.commit()

        print(
            f"☁ Activity attendance DELETE accepted → "
            f"{deleted} rows"
        )

        return {
            "status": "success",
            "table": "activity_attendance",
            "rows_deleted": deleted
        }

    except Exception as e:

        conn.rollback()

        print(
            "❌ Activity attendance cloud DELETE error:",
            e
        )

        raise HTTPException(
            status_code=500,
            detail=str(e)
        )

    finally:

        release_db(conn)


# ============================================================
# 🔎 TRANSFER-IN ATTENDANCE — CLOUD FULL DIAGNOSTIC
# ============================================================

@app.get("/diagnostic/attendance-transfer-in")
def diagnostic_attendance_transfer_in(
    sbrn: str,
    semester: str
):
    """
    READ-ONLY diagnostic.

    Shows ALL Transfer-In attendance rows for:
        SBRN + Semester

    This is specifically used to detect:
        - current subject-ID rows
        - legacy subject-name rows
        - duplicate logical records
    """

    conn = connect_db()
    cur = conn.cursor()

    try:

        print()
        print("=" * 90)
        print("🔎 TRANSFER-IN ATTENDANCE — CLOUD FULL DIAGNOSTIC")
        print("=" * 90)
        print(f"SBRN     : {sbrn}")
        print(f"Semester : {semester}")
        print("-" * 90)

        cur.execute("""
            SELECT
                id,
                sbrn,
                semester,
                subject,
                previous_institution,
                total_delivered,
                total_attended,
                remarks,
                version,
                sync_pending,
                last_updated
            FROM attendance_transfer_in
            WHERE TRIM(sbrn) = TRIM(%s)
              AND LOWER(TRIM(semester))
                  = LOWER(TRIM(%s))
            ORDER BY id
        """, (
            sbrn,
            semester
        ))

        rows = cur.fetchall()

        print(
            f"☁ Cloud rows found : {len(rows)}"
        )

        for row in rows:

            print(
                "   "
                f"ID={row[0]} | "
                f"SBRN={row[1]} | "
                f"Semester={row[2]} | "
                f"Subject={row[3]} | "
                f"Delivered={row[5]} | "
                f"Attended={row[6]} | "
                f"Pending={row[9]}"
            )

        print("=" * 90)

        return {
            "status": "success",
            "sbrn": sbrn,
            "semester": semester,
            "count": len(rows),
            "records": [
                {
                    "id": r[0],
                    "sbrn": r[1],
                    "semester": r[2],
                    "subject": r[3],
                    "previous_institution": r[4],
                    "total_delivered": r[5],
                    "total_attended": r[6],
                    "remarks": r[7],
                    "version": r[8],
                    "sync_pending": r[9],
                    "last_updated": (
                        r[10].isoformat()
                        if r[10]
                        else None
                    )
                }
                for r in rows
            ]
        }

    except Exception as e:

        print(
            "❌ Transfer-In diagnostic failed:",
            e
        )

        raise HTTPException(
            status_code=500,
            detail=str(e)
        )

    finally:

        release_db(conn)


# ======================================================
# UNIVERSAL SYNC DOWNLOAD (SAFE + FAST)
# ======================================================

# ======================================================
# UNIVERSAL SYNC DOWNLOAD
# TIMETABLE-SAFE VERSION
# ======================================================
@app.get("/sync-generic/{table_name}")
def universal_sync_download(
    table_name: str,
    since: Optional[str] = None
):

    conn = None

    try:

        # ==================================================
        # 1. BASIC TABLE NAME VALIDATION
        # ==================================================

        # Only allow normal PostgreSQL identifier characters.
        # This keeps the dynamic SELECT safe.
        import re

        if not re.fullmatch(
            r"[A-Za-z_][A-Za-z0-9_]*",
            table_name
        ):
            raise HTTPException(
                status_code=400,
                detail="Invalid table name"
            )

        # ==================================================
        # 2. CONNECT TO CLOUD DATABASE
        # ==================================================

        conn = connect_db()
        cur = conn.cursor()

        # ==================================================
        # 3. VERIFY THAT THE TABLE ACTUALLY EXISTS
        # ==================================================

        cur.execute(
            """
            SELECT EXISTS (
                SELECT 1
                FROM information_schema.tables
                WHERE table_schema = 'public'
                  AND table_name = %s
            )
            """,
            (table_name,)
        )

        table_exists = cur.fetchone()[0]

        if not table_exists:

            raise HTTPException(
                status_code=404,
                detail=(
                    f"Cloud table '{table_name}' "
                    f"does not exist."
                )
            )

        # ==================================================
        # 4. PROTECT PRIVATE TABLES
        # ==================================================

        protected_tables = {
            "users",
            "pg_stat_statements",
        }

        if table_name in protected_tables:

            raise HTTPException(
                status_code=403,
                detail=(
                    f"Table '{table_name}' "
                    f"is not available for sync."
                )
            )

        # ==================================================
        # 5. GET TABLE COLUMNS
        # ==================================================

        cur.execute(
            """
            SELECT
                column_name,
                data_type
            FROM information_schema.columns
            WHERE table_schema = 'public'
              AND table_name = %s
            ORDER BY ordinal_position
            """,
            (table_name,)
        )

        column_info = cur.fetchall()

        if not column_info:

            raise HTTPException(
                status_code=404,
                detail=(
                    f"No columns found for "
                    f"table '{table_name}'."
                )
            )

        columns_in_table = [
            row[0]
            for row in column_info
        ]

        column_types = {
            row[0]: row[1]
            for row in column_info
        }

        has_last_updated = (
            "last_updated" in columns_in_table
        )

        # ==================================================
        # 6. DEBUG INFORMATION
        # ==================================================

        print("\n" + "=" * 80)
        print("☁ UNIVERSAL CLOUD DOWNLOAD")
        print("=" * 80)

        print(
            "Table            :",
            table_name
        )

        print(
            "Since            :",
            since
        )

        print(
            "Table exists     :",
            table_exists
        )

        print(
            "Has last_updated :",
            has_last_updated
        )

        print(
            "Columns          :",
            ", ".join(columns_in_table)
        )

        # Special timetable diagnostics
        if table_name == "timetable_slots":

            print(
                "🕒 TIMETABLE CLOUD DOWNLOAD REQUEST"
            )

        # Special subject-semester-map diagnostics
        if table_name == "subject_semester_map":

            print(
                "📚 SUBJECT_SEMESTER_MAP "
                "CLOUD DOWNLOAD REQUEST"
            )

        # ==================================================
        # 7. BUILD BASE QUERY
        # ==================================================

        query = (
            f'SELECT * FROM "{table_name}"'
        )

        params = ()

        # ==================================================
        # 8. INCREMENTAL SYNC
        # ==================================================

        if since and has_last_updated:

            try:

                parsed_since = datetime.fromisoformat(
                    since
                )

            except ValueError:

                raise HTTPException(
                    status_code=400,
                    detail=(
                        "Invalid 'since' timestamp format. "
                        "Expected ISO format."
                    )
                )

            last_updated_type = (
                column_types.get(
                    "last_updated",
                    ""
                ).lower()
            )

            # ------------------------------------------------
            # PostgreSQL DATE / TIMESTAMP
            # ------------------------------------------------

            if last_updated_type in (
                "date",
                "timestamp without time zone",
                "timestamp with time zone",
            ):

                query += """
                    WHERE last_updated > %s
                """

                params = (
                    parsed_since,
                )

            # ------------------------------------------------
            # TEXT / VARCHAR / OTHER
            # ------------------------------------------------

            else:

                query += """
                    WHERE last_updated > %s
                """

                params = (
                    parsed_since.isoformat(),
                )

        # ==================================================
        # 9. ORDERING
        # ==================================================

        if has_last_updated:

            query += """
                ORDER BY last_updated ASC
            """

        else:

            query += """
                ORDER BY 1
            """

        # ==================================================
        # 10. EXECUTE QUERY
        # ==================================================

        print(
            "☁ Executing:",
            query
        )

        print(
            "☁ Parameters:",
            params
        )

        cur.execute(
            query,
            params
        )

        rows = cur.fetchall() or []

        # ==================================================
        # 11. GET RESULT COLUMNS
        # ==================================================

        if cur.description:

            columns = [
                description[0]
                for description in cur.description
            ]

        else:

            columns = []

        print(
            f"☁ Rows returned: {len(rows)}"
        )

        # ==================================================
        # 12. BUILD JSON-SAFE RECORDS
        # ==================================================

        records = []

        latest_sync = None

        for row in rows:

            record = dict(
                zip(
                    columns,
                    row
                )
            )

            # ----------------------------------------------
            # Convert PostgreSQL values to JSON-safe values
            # ----------------------------------------------

            for key, value in list(
                record.items()
            ):

                if value is None:
                    continue

                # datetime / date / time
                if hasattr(
                    value,
                    "isoformat"
                ):

                    try:

                        record[key] = (
                            value.isoformat()
                        )

                    except Exception:
                        pass

                # Decimal
                elif hasattr(
                    value,
                    "as_tuple"
                ):

                    try:

                        record[key] = float(
                            value
                        )

                    except Exception:
                        pass

            # ----------------------------------------------
            # Track latest synchronization timestamp
            # ----------------------------------------------

            if (
                "last_updated" in record
                and record["last_updated"] is not None
            ):

                latest_sync = (
                    record["last_updated"]
                )

            records.append(
                record
            )

        # ==================================================
        # 13. TABLE-SPECIFIC DEBUGGING
        # ==================================================

        if table_name == "timetable_slots":

            print(
                "🕒 TIMETABLE DOWNLOAD SUCCESS"
            )

            print(
                "   Rows   :",
                len(records)
            )

            print(
                "   Latest :",
                latest_sync
            )

        if table_name == "subject_semester_map":

            print(
                "📚 SUBJECT_SEMESTER_MAP "
                "DOWNLOAD SUCCESS"
            )

            print(
                "   Rows   :",
                len(records)
            )

            print(
                "   Latest :",
                latest_sync
            )

            # Print a small diagnostic preview.
            # This does not modify the data.
            if records:

                print(
                    "   Preview:"
                )

                for record in records[:10]:

                    print(
                        "    ",
                        {
                            "subject_id":
                                record.get(
                                    "subject_id"
                                ),
                            "semester":
                                record.get(
                                    "semester"
                                ),
                            "department":
                                record.get(
                                    "department"
                                ),
                            "section":
                                record.get(
                                    "section"
                                ),
                        }
                    )

            else:

                print(
                    "   ⚠ No subject-semester "
                    "mappings returned from Cloud."
                )

        # ==================================================
        # 14. RESPONSE
        # ==================================================

        response = {
            "status": "success",
            "table": table_name,
            "count": len(records),
            "latest_sync": latest_sync,
            "records": records
        }

        print(
            "☁ Cloud download response prepared"
        )

        print(
            "   Table:",
            table_name
        )

        print(
            "   Count:",
            len(records)
        )

        print(
            "=" * 80
        )

        return response

    # ==================================================
    # 15. PRESERVE HTTP ERRORS
    # ==================================================

    except HTTPException:

        raise

    # ==================================================
    # 16. OTHER SERVER / DATABASE ERROR
    # ==================================================

    except Exception as e:

        print("\n" + "=" * 80)
        print(
            "❌ UNIVERSAL CLOUD DOWNLOAD FAILED"
        )
        print("=" * 80)

        print(
            "Table :",
            table_name
        )

        print(
            "Since :",
            since
        )

        print(
            "Error :",
            repr(e)
        )

        import traceback

        traceback.print_exc()

        # Roll back any transaction state that may
        # have been left open by PostgreSQL.
        if conn:

            try:
                conn.rollback()
            except Exception:
                pass

        raise HTTPException(
            status_code=500,
            detail=str(e)
        )

    # ==================================================
    # 17. RELEASE CONNECTION
    # ==================================================

    finally:

        if conn:

            try:

                release_db(
                    conn
                )

            except Exception:

                pass


# ======================================================
# 🔥 RESULT SUBJECTS SYNC
# LOCAL SQLITE → CLOUD POSTGRESQL
#
# IMPORTANT:
# ❌ NEVER SEND LOCAL SQLITE "id"
# ✅ CLOUD GENERATES ITS OWN SERIAL ID
# ✅ UPSERT USING:
#    (sbrn, semester, subject_id, attempt)
# ======================================================

@app.post("/sync/result_subjects")
def sync_result_subjects(records: list = Body(...)):

    if not records:
        return {
            "status": "no_data",
            "rows": 0
        }

    def safe_float(value):
        """
        Convert marks/max_marks safely.

        Grades such as A/B/S are not converted here because
        grade is stored separately.
        """
        if value is None:
            return None

        try:
            text = str(value).strip()

            if text == "":
                return None

            return float(text)

        except (ValueError, TypeError):
            return None

    conn = None
    cur = None

    clean_records = []

    try:

        conn = connect_db()
        cur = conn.cursor()

        print("\n" + "=" * 80)
        print("☁ RESULT SUBJECTS SYNC STARTED")
        print("📦 Incoming rows:", len(records))
        print("=" * 80)

        # ==================================================
        # CLEAN / VALIDATE RECORDS
        # ==================================================

        for index, r in enumerate(records, start=1):

            try:

                if not isinstance(r, dict):
                    print(
                        f"⚠ Skipping result_subjects row "
                        f"{index}: not a dictionary"
                    )
                    continue

                sbrn = r.get("sbrn")
                semester = r.get("semester")
                subject_id = r.get("subject_id")
                attempt = r.get("attempt")

                # ------------------------------------------
                # REQUIRED UNIQUE KEY
                # ------------------------------------------

                if not sbrn:
                    print(f"⚠ Skipping row {index}: missing sbrn")
                    continue

                if semester is None or str(semester).strip() == "":
                    print(f"⚠ Skipping row {index}: missing semester")
                    continue

                if not subject_id:
                    print(
                        f"⚠ Skipping row {index}: "
                        f"missing subject_id"
                    )
                    continue

                if attempt is None:
                    print(f"⚠ Skipping row {index}: missing attempt")
                    continue

                try:
                    attempt_value = int(attempt)
                except (ValueError, TypeError):
                    print(
                        f"⚠ Skipping row {index}: "
                        f"invalid attempt={attempt}"
                    )
                    continue

                # ------------------------------------------
                # NORMALIZED RECORD
                #
                # 🚨 NOTICE:
                # THERE IS NO "id" HERE.
                # ------------------------------------------

                clean = {
                    "sbrn": str(sbrn).strip(),
                    "semester": str(semester).strip(),
                    "subject_id": str(subject_id).strip(),
                    "attempt": attempt_value,

                    "marks_obtained": safe_float(
                        r.get("marks_obtained")
                    ),

                    "max_marks": safe_float(
                        r.get("max_marks")
                    ),

                    "grade": (
                        str(r.get("grade")).strip()
                        if r.get("grade") is not None
                        else None
                    ),

                    "status": (
                        str(r.get("status")).strip()
                        if r.get("status") is not None
                        else None
                    ),

                    "last_updated": (
                        r.get("last_updated")
                        or datetime.utcnow()
                    ),

                    "version": int(r.get("version") or 1)
                }

                clean_records.append(clean)

                print(
                    f"✅ SUBJECT ROW {index}: "
                    f"{clean['sbrn']} | "
                    f"Sem {clean['semester']} | "
                    f"{clean['subject_id']} | "
                    f"Attempt {clean['attempt']} | "
                    f"Grade {clean['grade']} | "
                    f"Version {clean['version']}"
                )

            except Exception as e:

                print(
                    f"❌ Failed to prepare "
                    f"result_subjects row {index}: {e}"
                )

        # ==================================================
        # NOTHING VALID
        # ==================================================

        if not clean_records:

            print("⚠ No valid result_subjects records")

            return {
                "status": "no_valid_records",
                "rows": 0
            }

        # ==================================================
        # ENSURE REQUIRED UNIQUE CONSTRAINT EXISTS
        #
        # This is the REAL logical key of a result.
        # ==================================================

        cur.execute("""
            CREATE UNIQUE INDEX IF NOT EXISTS
            uq_result_subjects_sync_key
            ON result_subjects
            (
                sbrn,
                semester,
                subject_id,
                attempt
            )
        """)

        # ==================================================
        # UPSERT
        #
        # 🚨 VERY IMPORTANT:
        #
        # DO NOT INSERT "id".
        #
        # PostgreSQL generates its own ID.
        # ==================================================

        query = """
            INSERT INTO result_subjects
            (
                sbrn,
                semester,
                subject_id,
                attempt,
                marks_obtained,
                max_marks,
                grade,
                status,
                last_updated,
                version
            )
            VALUES
            (
                %(sbrn)s,
                %(semester)s,
                %(subject_id)s,
                %(attempt)s,
                %(marks_obtained)s,
                %(max_marks)s,
                %(grade)s,
                %(status)s,
                %(last_updated)s,
                %(version)s
            )

            ON CONFLICT
            (
                sbrn,
                semester,
                subject_id,
                attempt
            )

            DO UPDATE SET

                marks_obtained = EXCLUDED.marks_obtained,

                max_marks = EXCLUDED.max_marks,

                grade = EXCLUDED.grade,

                status = EXCLUDED.status,

                last_updated = EXCLUDED.last_updated,

                version = EXCLUDED.version
        """

        # ==================================================
        # EXECUTE
        # ==================================================

        execute_batch(
            cur,
            query,
            clean_records
        )

        # ==================================================
        # COMMIT ONLY AFTER SUCCESS
        # ==================================================

        conn.commit()

        print("\n" + "=" * 80)
        print(
            f"☁ RESULT SUBJECTS SYNC SUCCESS "
            f"→ {len(clean_records)} rows"
        )
        print("=" * 80)

        # ==================================================
        # OPTIONAL VERIFICATION
        # ==================================================

        for row in clean_records:

            cur.execute("""
                SELECT
                    id,
                    sbrn,
                    semester,
                    subject_id,
                    attempt,
                    grade,
                    status,
                    version,
                    last_updated
                FROM result_subjects
                WHERE sbrn=%s
                  AND semester=%s
                  AND subject_id=%s
                  AND attempt=%s
            """, (
                row["sbrn"],
                row["semester"],
                row["subject_id"],
                row["attempt"]
            ))

            db_row = cur.fetchone()

            if db_row:
                print(
                    "✅ CLOUD RESULT SUBJECT:",
                    db_row
                )

        return {
            "status": "success",
            "rows": len(clean_records)
        }

    except Exception as e:

        if conn:
            try:
                conn.rollback()
            except Exception:
                pass

        print("\n" + "=" * 80)
        print("❌ RESULT SUBJECTS SYNC FAILED")
        print("❌ ERROR:", str(e))
        print("=" * 80)

        # IMPORTANT:
        # Returning HTTP 500 causes the desktop sync code
        # to correctly treat this as a FAILED synchronization.
        raise HTTPException(
            status_code=500,
            detail=str(e)
        )

    finally:

        if conn:
            try:
                release_db(conn)
            except Exception:
                pass


# ======================================================
# 🔥 RESULTS SEMESTER SYNC
# LOCAL SQLITE → CLOUD POSTGRESQL
#
# IMPORTANT:
# ❌ NEVER SEND LOCAL SQLITE "id"
# ✅ CLOUD GENERATES ITS OWN SERIAL ID
# ✅ UPSERT USING:
#    (sbrn, semester, attempt)
# ======================================================

@app.post("/sync/results_semester")
def sync_results_semester(records: list = Body(...)):

    if not records:
        return {
            "status": "no_data",
            "rows": 0
        }

    def safe_float(value):
        """
        Convert numeric values safely.
        """

        if value is None:
            return None

        try:

            text = str(value).strip()

            if text == "":
                return None

            return float(text)

        except (ValueError, TypeError):

            return None

    conn = None
    cur = None

    clean_records = []

    try:

        conn = connect_db()
        cur = conn.cursor()

        print("\n" + "=" * 80)
        print("☁ RESULTS SEMESTER SYNC STARTED")
        print("📦 Incoming rows:", len(records))
        print("=" * 80)

        # ==================================================
        # CLEAN / VALIDATE RECORDS
        # ==================================================

        for index, r in enumerate(records, start=1):

            try:

                if not isinstance(r, dict):

                    print(
                        f"⚠ Skipping semester row "
                        f"{index}: not a dictionary"
                    )

                    continue

                sbrn = r.get("sbrn")
                semester = r.get("semester")
                attempt = r.get("attempt")

                # ------------------------------------------
                # REQUIRED UNIQUE KEY
                # ------------------------------------------

                if not sbrn:

                    print(
                        f"⚠ Skipping semester row "
                        f"{index}: missing sbrn"
                    )

                    continue

                if semester is None or str(semester).strip() == "":

                    print(
                        f"⚠ Skipping semester row "
                        f"{index}: missing semester"
                    )

                    continue

                if attempt is None:

                    print(
                        f"⚠ Skipping semester row "
                        f"{index}: missing attempt"
                    )

                    continue

                try:

                    attempt_value = int(attempt)

                except (ValueError, TypeError):

                    print(
                        f"⚠ Skipping semester row "
                        f"{index}: invalid attempt={attempt}"
                    )

                    continue

                # ------------------------------------------
                # VERSION
                # ------------------------------------------

                try:

                    version_value = int(
                        r.get("version") or 1
                    )

                except (ValueError, TypeError):

                    version_value = 1

                # ------------------------------------------
                # NORMALIZED RECORD
                #
                # 🚨 NO "id"
                # ------------------------------------------

                clean = {

                    "sbrn": str(sbrn).strip(),

                    "semester": str(
                        semester
                    ).strip(),

                    "attempt": attempt_value,

                    "total_marks": safe_float(
                        r.get("total_marks")
                    ),

                    "percentage": safe_float(
                        r.get("percentage")
                    ),

                    "result_status": (
                        str(
                            r.get("result_status")
                        ).strip()
                        if r.get("result_status") is not None
                        else None
                    ),

                    "sgpa": safe_float(
                        r.get("sgpa")
                    ),

                    "created_at": (
                        r.get("created_at")
                        or datetime.utcnow()
                    ),

                    "last_updated": (
                        r.get("last_updated")
                        or datetime.utcnow()
                    ),

                    "version": version_value
                }

                clean_records.append(clean)

                print(
                    f"✅ SEMESTER ROW {index}: "
                    f"{clean['sbrn']} | "
                    f"Sem {clean['semester']} | "
                    f"Attempt {clean['attempt']} | "
                    f"SGPA {clean['sgpa']} | "
                    f"% {clean['percentage']} | "
                    f"Status {clean['result_status']} | "
                    f"Version {clean['version']}"
                )

            except Exception as e:

                print(
                    f"❌ Failed to prepare "
                    f"results_semester row {index}: {e}"
                )

        # ==================================================
        # NOTHING VALID
        # ==================================================

        if not clean_records:

            print("⚠ No valid results_semester records")

            return {
                "status": "no_valid_records",
                "rows": 0
            }

        # ==================================================
        # ENSURE UNIQUE RESULT KEY
        # ==================================================

        cur.execute("""
            CREATE UNIQUE INDEX IF NOT EXISTS
            uq_results_semester_sync_key
            ON results_semester
            (
                sbrn,
                semester,
                attempt
            )
        """)

        # ==================================================
        # UPSERT
        #
        # 🚨 NO LOCAL SQLITE ID
        # ==================================================

        query = """
            INSERT INTO results_semester
            (
                sbrn,
                semester,
                attempt,
                total_marks,
                percentage,
                result_status,
                sgpa,
                created_at,
                last_updated,
                version
            )
            VALUES
            (
                %(sbrn)s,
                %(semester)s,
                %(attempt)s,
                %(total_marks)s,
                %(percentage)s,
                %(result_status)s,
                %(sgpa)s,
                %(created_at)s,
                %(last_updated)s,
                %(version)s
            )

            ON CONFLICT
            (
                sbrn,
                semester,
                attempt
            )

            DO UPDATE SET

                total_marks =
                    EXCLUDED.total_marks,

                percentage =
                    EXCLUDED.percentage,

                result_status =
                    EXCLUDED.result_status,

                sgpa =
                    EXCLUDED.sgpa,

                last_updated =
                    EXCLUDED.last_updated,

                version =
                    EXCLUDED.version

                -- IMPORTANT:
                -- created_at is NOT changed on update.
        """

        # ==================================================
        # EXECUTE
        # ==================================================

        execute_batch(
            cur,
            query,
            clean_records
        )

        # ==================================================
        # COMMIT
        # ==================================================

        conn.commit()

        print("\n" + "=" * 80)
        print(
            f"☁ RESULTS SEMESTER SYNC SUCCESS "
            f"→ {len(clean_records)} rows"
        )
        print("=" * 80)

        # ==================================================
        # VERIFY
        # ==================================================

        for row in clean_records:

            cur.execute("""
                SELECT
                    id,
                    sbrn,
                    semester,
                    attempt,
                    total_marks,
                    percentage,
                    sgpa,
                    result_status,
                    version,
                    last_updated
                FROM results_semester
                WHERE sbrn=%s
                  AND semester=%s
                  AND attempt=%s
            """, (
                row["sbrn"],
                row["semester"],
                row["attempt"]
            ))

            db_row = cur.fetchone()

            if db_row:

                print(
                    "✅ CLOUD SEMESTER RESULT:",
                    db_row
                )

        return {
            "status": "success",
            "rows": len(clean_records)
        }

    except Exception as e:

        if conn:

            try:
                conn.rollback()
            except Exception:
                pass

        print("\n" + "=" * 80)
        print("❌ RESULTS SEMESTER SYNC FAILED")
        print("❌ ERROR:", str(e))
        print("=" * 80)

        # VERY IMPORTANT:
        # HTTP 500 must reach the desktop.
        raise HTTPException(
            status_code=500,
            detail=str(e)
        )

    finally:

        if conn:

            try:
                release_db(conn)
            except Exception:
                pass

# ======================================================
# 🔥 SYNC ATTENDANCE (DESKTOP / FLUTTER → CLOUD)
# FINAL: SAME LOGICAL ROW UPDATE
#
# ✔ attended preserved
# ✔ periods preserved
# ✔ section A/B preserved
# ✔ theory section ALL
# ✔ newer timestamp wins
# ======================================================

@app.post("/sync/attendance")
def sync_attendance_to_cloud(records: list = Body(...)):

    if not records:
        return {
            "status": "no_data",
            "rows_processed": 0
        }

    conn = connect_db()
    cur = conn.cursor()

    try:

        normalized_records = []

        for rec in records:

            if not isinstance(rec, dict):
                continue

            # ==================================================
            # BASIC FIELDS
            # ==================================================

            sbrn = str(
                rec.get("sbrn") or ""
            ).strip()

            subject_id = str(
                rec.get("subject_id")
                or rec.get("subject")
                or ""
            ).strip().upper()

            subject = str(
                rec.get("subject")
                or subject_id
                or ""
            ).strip().upper()

            semester = str(
                rec.get("semester") or ""
            ).strip()

            class_date = str(
                rec.get("class_date")
                or rec.get("date")
                or ""
            ).strip()

            # ==================================================
            # 🔥 SECTION NORMALIZATION
            #
            # THEORY     → ALL
            # PRACTICAL  → A / B
            # ==================================================

            section = str(
                rec.get("section") or "ALL"
            ).strip().upper()

            if not section:
                section = "ALL"

            # Practical sections must remain A/B
            if subject_id.endswith("_P"):

                if section not in ("A", "B"):
                    section = "ALL"

            else:

                # Theory attendance is always ALL
                section = "ALL"

            # ==================================================
            # REQUIRED KEY VALIDATION
            # ==================================================

            if not (
                sbrn
                and subject_id
                and semester
                and class_date
            ):
                continue

            # ==================================================
            # 🔥 SAFE ATTENDED NORMALIZATION
            # ==================================================

            raw_attended = rec.get(
                "attended",
                0
            )

            if isinstance(raw_attended, str):

                attended = (
                    1
                    if raw_attended.strip().upper()
                    in (
                        "1",
                        "TRUE",
                        "P",
                        "PRESENT"
                    )
                    else 0
                )

            else:

                attended = (
                    1
                    if raw_attended
                    else 0
                )

            # ==================================================
            # 🔥 PERIODS
            #
            # 1-period class → 1
            # 2-period class → 2
            #
            # IMPORTANT:
            # Do NOT calculate it here.
            # It must come from desktop timetable logic.
            # ==================================================

            raw_periods = rec.get(
                "periods",
                0
            )

            try:

                periods = int(
                    raw_periods or 0
                )

            except (TypeError, ValueError):

                periods = 0

            if periods < 0:
                periods = 0

            # ==================================================
            # TIMESTAMP
            # ==================================================

            last_updated = (
                rec.get("last_updated")
                or datetime.utcnow()
            )

            # ==================================================
            # NORMALIZED RECORD
            # ==================================================

            normalized_records.append({

                "sbrn": sbrn,

                "subject_id": subject_id,

                "subject": subject,

                "semester": semester,

                "section": section,

                "class_date": class_date,

                "attended": attended,

                "periods": periods,

                "last_updated": last_updated,
            })

        # ==================================================
        # NO VALID RECORDS
        # ==================================================

        if not normalized_records:

            return {
                "status": "no_valid_records",
                "rows_processed": 0
            }

        # ==================================================
        # 🔥 TRUE UPSERT
        #
        # SAME:
        # SBRN + SUBJECT + SEMESTER + SECTION + DATE
        #
        # → UPDATE existing row
        # → INSERT if row doesn't exist
        # ==================================================

        execute_batch(
            cur,
            """
            INSERT INTO attendance_daily
            (
                sbrn,
                subject_id,
                subject,
                semester,
                section,
                class_date,
                attended,
                periods,
                last_updated
            )
            VALUES
            (
                %(sbrn)s,
                %(subject_id)s,
                %(subject)s,
                %(semester)s,
                %(section)s,
                %(class_date)s,
                %(attended)s,
                %(periods)s,
                %(last_updated)s
            )

            ON CONFLICT
            (
                sbrn,
                subject_id,
                semester,
                section,
                class_date
            )

            DO UPDATE SET

                subject =
                    EXCLUDED.subject,

                attended =
                    EXCLUDED.attended,

                periods =
                    EXCLUDED.periods,

                last_updated =
                    EXCLUDED.last_updated

            WHERE
                attendance_daily.last_updated IS NULL

                OR

                attendance_daily.last_updated
                < EXCLUDED.last_updated
            """,
            normalized_records
        )

        conn.commit()

        # ==================================================
        # 🔔 REALTIME UPDATE
        # ==================================================

        try:

            loop = asyncio.get_running_loop()

            loop.create_task(
                broadcast_event(
                    "attendance_daily"
                )
            )

        except RuntimeError:
            pass

        return {
            "status": "success",
            "rows_processed": len(
                normalized_records
            )
        }

    except Exception as e:

        conn.rollback()

        raise HTTPException(
            status_code=500,
            detail=str(e)
        )

    finally:

        release_db(conn)

# ======================================================
# 🔥 INCREMENTAL ATTENDANCE SYNC (DESKTOP-ALIGNED SAFE)
# ======================================================

# ======================================================
# 🔥 ATTENDANCE BATCH SYNC (DESKTOP → CLOUD)
# ======================================================
@app.post("/sync-attendance-batch")
def sync_attendance_batch(
    records: list = Body(...)
):
    """
    Desktop → Cloud attendance batch synchronization.

    Receives JSON-safe attendance records from the desktop
    attendance_batch_queue processor and safely UPSERTS them
    into PostgreSQL attendance_daily.

    IMPORTANT:
    - Uses the existing attendance_daily logical key.
    - Does NOT delete existing cloud records.
    - Does NOT overwrite newer cloud records with older data.
    - Preserves attended and periods values.
    - Broadcasts attendance_daily after successful sync.
    """

    if not records:
        return {
            "ok": True,
            "status": "no_data",
            "rows_processed": 0
        }

    conn = connect_db()
    cur = conn.cursor()

    try:

        # ==================================================
        # NORMALIZE / VALIDATE RECORDS
        # ==================================================

        normalized_records = []

        for row in records:

            if not isinstance(row, dict):
                continue

            sbrn = row.get("sbrn")
            subject_id = row.get("subject_id")
            subject = row.get("subject")
            semester = row.get("semester")
            section = row.get("section")
            class_date = row.get("class_date")
            attended = row.get("attended", 0)
            periods = row.get("periods", 0)
            last_updated = row.get("last_updated")

            # --------------------------------------------------
            # Required fields
            # --------------------------------------------------

            if not sbrn:
                continue

            if not subject_id:
                continue

            if not semester:
                continue

            if not section:
                continue

            if not class_date:
                continue

            # --------------------------------------------------
            # Safe defaults
            # --------------------------------------------------

            if subject is None:
                subject = subject_id

            try:
                attended = int(attended or 0)
            except Exception:
                attended = 0

            try:
                periods = int(periods or 0)
            except Exception:
                periods = 0

            # --------------------------------------------------
            # Normalize attendance value
            # --------------------------------------------------

            attended = 1 if attended else 0

            # --------------------------------------------------
            # Normalize date
            # --------------------------------------------------

            if hasattr(class_date, "isoformat"):
                class_date = class_date.isoformat()

            class_date = str(class_date).strip()

            # --------------------------------------------------
            # Normalize timestamp
            # --------------------------------------------------

            if last_updated is None:
                last_updated = datetime.utcnow()

            normalized_records.append({
                "sbrn": str(sbrn).strip(),
                "subject_id": str(subject_id).strip(),
                "subject": str(subject).strip(),
                "semester": str(semester).strip(),
                "section": str(section).strip(),
                "class_date": class_date,
                "attended": attended,
                "periods": periods,
                "last_updated": last_updated
            })

        # ==================================================
        # NOTHING VALID
        # ==================================================

        if not normalized_records:

            return {
                "ok": True,
                "status": "no_valid_data",
                "rows_processed": 0
            }

        # ==================================================
        # UPSERT ATTENDANCE
        # ==================================================

        query = """
        INSERT INTO attendance_daily
        (
            sbrn,
            subject_id,
            subject,
            semester,
            section,
            class_date,
            attended,
            periods,
            last_updated
        )
        VALUES
        (
            %(sbrn)s,
            %(subject_id)s,
            %(subject)s,
            %(semester)s,
            %(section)s,
            %(class_date)s,
            %(attended)s,
            %(periods)s,
            %(last_updated)s
        )

        ON CONFLICT
        (
            sbrn,
            subject_id,
            semester,
            section,
            class_date
        )

        DO UPDATE SET

            subject =
                EXCLUDED.subject,

            attended =
                EXCLUDED.attended,

            periods =
                EXCLUDED.periods,

            last_updated =
                EXCLUDED.last_updated

        WHERE
            attendance_daily.last_updated IS NULL

            OR

            EXCLUDED.last_updated IS NULL

            OR

            attendance_daily.last_updated
            < EXCLUDED.last_updated
        """

        execute_batch(
            cur,
            query,
            normalized_records
        )

        # ==================================================
        # COMMIT
        # ==================================================

        conn.commit()

        rows_processed = len(normalized_records)

        print()
        print("=" * 80)
        print("☁ ATTENDANCE BATCH SYNC SUCCESS")
        print("=" * 80)
        print(
            f"📦 Records received : {len(records)}"
        )
        print(
            f"💾 Records processed: {rows_processed}"
        )
        print("=" * 80)

        # ==================================================
        # 🔔 REALTIME BROADCAST
        # ==================================================

        try:

            loop = asyncio.get_running_loop()

            loop.create_task(
                broadcast_event(
                    "attendance_daily"
                )
            )

        except RuntimeError:
            pass

        # ==================================================
        # SUCCESS RESPONSE
        # ==================================================

        return {
            "ok": True,
            "status": "success",
            "rows_processed": rows_processed
        }

    # ======================================================
    # ERROR HANDLING
    # ======================================================

    except Exception as e:

        conn.rollback()

        print()
        print("=" * 80)
        print("❌ ATTENDANCE BATCH SYNC FAILED")
        print("=" * 80)
        print("❌ ERROR:", str(e))
        print("=" * 80)

        import traceback
        traceback.print_exc()

        raise HTTPException(
            status_code=500,
            detail=str(e)
        )

    # ======================================================
    # RELEASE CONNECTION
    # ======================================================

    finally:

        release_db(conn)
# ======================================================
# RESET TIMETABLE (DESKTOP → CLOUD)
# ======================================================

@app.delete("/sync/timetable")
def reset_timetable_from_desktop(department: str, semester: str):

    conn = connect_db()
    cur = conn.cursor()

    try:
        cur.execute("""
            DELETE FROM timetable_slots
            WHERE LOWER(department)=LOWER(%s)
              AND LOWER(semester)=LOWER(%s)
        """, (department, semester))

        conn.commit()
        release_db(conn)

        return {"status": "deleted"}

    except Exception as e:
        release_db(conn)
        raise HTTPException(status_code=500, detail=str(e))
    
@app.delete("/sync/full-reset")
@app.post("/admin/full-reset-cloud")
def full_reset_cloud(secret: str):

    # 🔐 SECURITY CHECK
    if secret != "ADMIN_RESET_123":
        raise HTTPException(status_code=403, detail="Unauthorized")

    conn = connect_db()
    cur = conn.cursor()

    try:
        # 🔍 Get all tables
        cur.execute("""
            SELECT tablename
            FROM pg_tables
            WHERE schemaname='public'
        """)

        tables = [row[0] for row in cur.fetchall()]

        protected = {"users"}  # protect login accounts

        for table in tables:
            if table not in protected:

                print(f"⚠️ Truncating table: {table}")

                # ✅ FIX: NO semicolon
                cur.execute(f'TRUNCATE TABLE "{table}" RESTART IDENTITY CASCADE')

        conn.commit()
        print("✅ CLOUD RESET COMPLETE")

    except Exception as e:
        conn.rollback()
        print("❌ RESET ERROR:", e)
        release_db(conn)
        raise HTTPException(status_code=500, detail=str(e))

    release_db(conn)

    return {"status": "cloud_reset_complete"}


# ======================================================
# 🚀 ENTERPRISE FULL DATABASE SYNC (DELTA MODE)
# ======================================================

@app.get("/sync-all")
def sync_all_tables(since: Optional[str] = None):

    conn = connect_db()
    cur = conn.cursor()

    try:

        # ---------------------------------------------
        # Get all tables automatically
        # ---------------------------------------------
        cur.execute("""
            SELECT tablename
            FROM pg_tables
            WHERE schemaname = 'public'
        """)

        tables = [r[0] for r in cur.fetchall()]

        # ---------------------------------------------
        # Tables we NEVER expose
        # ---------------------------------------------
        excluded = {
            "users",
            "pg_stat_statements"
        }

        tables = [t for t in tables if t not in excluded]

        result = {}
        latest_sync = None

        for table in tables:

            try:

                # -------------------------------------
                # Check table columns
                # -------------------------------------
                cur.execute("""
                    SELECT column_name
                    FROM information_schema.columns
                    WHERE table_name=%s
                """, (table,))

                columns_in_table = [r[0] for r in cur.fetchall()]
                has_last_updated = "last_updated" in columns_in_table

                params = ()
                query = f'SELECT * FROM "{table}"'

                # -------------------------------------
                # Delta filtering
                # -------------------------------------
                if since and has_last_updated:

                    try:
                        parsed = datetime.fromisoformat(since)
                    except Exception:
                        raise HTTPException(
                            status_code=400,
                            detail="Invalid 'since' timestamp"
                        )

                    query += " WHERE last_updated > %s"
                    params = (parsed,)

                if has_last_updated:
                    query += " ORDER BY last_updated ASC"
                else:
                    query += " ORDER BY 1"

                cur.execute(query, params)

                rows = cur.fetchall() or []
                columns = [d[0] for d in cur.description] if cur.description else []

                records = []

                for row in rows:

                    rec = dict(zip(columns, row))

                    for k, v in rec.items():
                        if hasattr(v, "isoformat"):
                            rec[k] = v.isoformat()

                    if "last_updated" in rec:
                        latest_sync = rec["last_updated"]

                    records.append(rec)

                result[table] = records

            except Exception as table_error:

                print(f"⚠ Skip table {table}: {table_error}")
                result[table] = []

        return {
            "status": "success",
            "tables": result,
            "table_count": len(result),
            "latest_sync": latest_sync
        }

    except Exception as e:

        raise HTTPException(
            status_code=500,
            detail=f"Full sync failed: {str(e)}"
        )

    finally:

        try:
            cur.close()
        except:
            pass

        try:
            release_db(conn)
        except:
            pass
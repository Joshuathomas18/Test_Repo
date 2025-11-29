"""
Database module for SQLite operations with WAL mode.

Handles telemetry data persistence for the Slow-Path when network is unavailable.
"""

import sqlite3
import json
import logging
import os
from typing import List, Dict, Optional, Tuple
from datetime import datetime, timezone

logger = logging.getLogger(__name__)

# Maximum database size in bytes (1 GB)
MAX_DB_SIZE_BYTES = 1024 * 1024 * 1024


def init_database(db_path: str) -> sqlite3.Connection:
    """
    Initialize SQLite database with WAL mode enabled.
    
    Args:
        db_path: Path to the SQLite database file
        
    Returns:
        SQLite connection object with WAL mode enabled
    """
    # Ensure directory exists
    os.makedirs(os.path.dirname(db_path), exist_ok=True)
    
    conn = sqlite3.connect(db_path, check_same_thread=False)
    conn.row_factory = sqlite3.Row  # Enable column access by name
    
    # Enable WAL mode to reduce flash wear
    conn.execute("PRAGMA journal_mode = WAL")
    
    # Create table if it doesn't exist
    conn.execute("""
        CREATE TABLE IF NOT EXISTS TELEMETRY_BUFFER (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            timestamp_utc TEXT NOT NULL,
            payload TEXT NOT NULL,
            retry_count INTEGER DEFAULT 0,
            created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
        )
    """)
    
    # Create index on created_at for efficient FIFO ordering
    conn.execute("""
        CREATE INDEX IF NOT EXISTS idx_created_at 
        ON TELEMETRY_BUFFER(created_at)
    """)
    
    conn.commit()
    logger.info(f"Database initialized at {db_path} with WAL mode enabled")
    
    return conn


def insert_telemetry(
    conn: sqlite3.Connection,
    payload: Dict,
    timestamp: str
) -> int:
    """
    Insert telemetry data into the database.
    
    Args:
        conn: SQLite connection
        payload: Telemetry data dictionary
        timestamp: ISO8601 formatted timestamp string
        
    Returns:
        ID of the inserted record
    """
    payload_json = json.dumps(payload)
    
    cursor = conn.execute("""
        INSERT INTO TELEMETRY_BUFFER (timestamp_utc, payload, retry_count)
        VALUES (?, ?, ?)
    """, (timestamp, payload_json, 0))
    
    conn.commit()
    record_id = cursor.lastrowid
    logger.debug(f"Inserted telemetry record with ID {record_id}")
    
    return record_id


def fetch_batch(conn: sqlite3.Connection, limit: int = 50) -> List[Dict]:
    """
    Fetch a batch of telemetry records in FIFO order (oldest first).
    
    Args:
        conn: SQLite connection
        limit: Maximum number of records to fetch
        
    Returns:
        List of dictionaries containing id, timestamp_utc, payload (as dict), retry_count
    """
    cursor = conn.execute("""
        SELECT id, timestamp_utc, payload, retry_count
        FROM TELEMETRY_BUFFER
        ORDER BY id ASC
        LIMIT ?
    """, (limit,))
    
    records = []
    for row in cursor.fetchall():
        try:
            payload_dict = json.loads(row['payload'])
            records.append({
                'id': row['id'],
                'timestamp_utc': row['timestamp_utc'],
                'payload': payload_dict,
                'retry_count': row['retry_count']
            })
        except json.JSONDecodeError as e:
            logger.error(f"Failed to decode payload for record {row['id']}: {e}")
            continue
    
    return records


def delete_records(conn: sqlite3.Connection, record_ids: List[int]) -> int:
    """
    Atomically delete records by their IDs.
    
    Args:
        conn: SQLite connection
        record_ids: List of record IDs to delete
        
    Returns:
        Number of records deleted
    """
    if not record_ids:
        return 0
    
    # Use parameterized query with IN clause
    placeholders = ','.join('?' * len(record_ids))
    cursor = conn.execute(f"""
        DELETE FROM TELEMETRY_BUFFER
        WHERE id IN ({placeholders})
    """, record_ids)
    
    conn.commit()
    deleted_count = cursor.rowcount
    logger.info(f"Deleted {deleted_count} records from database")
    
    return deleted_count


def get_db_size(db_path: str) -> int:
    """
    Get the size of the database file in bytes.
    
    Args:
        db_path: Path to the SQLite database file
        
    Returns:
        Size in bytes, or 0 if file doesn't exist
    """
    if not os.path.exists(db_path):
        return 0
    
    try:
        # Get size of main database file
        db_size = os.path.getsize(db_path)
        
        # Also check for WAL file size
        wal_path = db_path + "-wal"
        if os.path.exists(wal_path):
            db_size += os.path.getsize(wal_path)
        
        return db_size
    except OSError as e:
        logger.error(f"Error getting database size: {e}")
        return 0


def evict_oldest(conn: sqlite3.Connection, count: int = 1000) -> int:
    """
    Delete the oldest records to free up space.
    
    Args:
        conn: SQLite connection
        count: Number of oldest records to delete
        
    Returns:
        Number of records actually deleted
    """
    cursor = conn.execute("""
        DELETE FROM TELEMETRY_BUFFER
        WHERE id IN (
            SELECT id FROM TELEMETRY_BUFFER
            ORDER BY id ASC
            LIMIT ?
        )
    """, (count,))
    
    conn.commit()
    deleted_count = cursor.rowcount
    
    # Vacuum to reclaim disk space
    if deleted_count > 0:
        conn.execute("VACUUM")
        logger.info(f"Evicted {deleted_count} oldest records and vacuumed database")
    
    return deleted_count


def check_and_evict_if_needed(conn: sqlite3.Connection, db_path: str) -> None:
    """
    Check database size and evict oldest records if over limit.
    
    This should be called before INSERT operations in the Slow-Path.
    
    Args:
        conn: SQLite connection
        db_path: Path to the database file
    """
    db_size = get_db_size(db_path)
    
    if db_size > MAX_DB_SIZE_BYTES:
        logger.warning(f"Database size ({db_size} bytes) exceeds limit ({MAX_DB_SIZE_BYTES} bytes). Evicting oldest records.")
        evict_oldest(conn, count=1000)
    else:
        logger.debug(f"Database size: {db_size} bytes (limit: {MAX_DB_SIZE_BYTES} bytes)")


def get_record_count(conn: sqlite3.Connection) -> int:
    """
    Get the total number of records in the buffer table.
    
    Args:
        conn: SQLite connection
        
    Returns:
        Total record count
    """
    cursor = conn.execute("SELECT COUNT(*) as count FROM TELEMETRY_BUFFER")
    row = cursor.fetchone()
    return row['count'] if row else 0

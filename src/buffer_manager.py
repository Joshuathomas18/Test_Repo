"""
BufferManager: The core engine that routes data through Fast-Path (RAM) or Slow-Path (SQLite).

This is the critical component that implements the bifurcation logic based on network status.
"""

import asyncio
import collections
import json
import logging
import sqlite3
from typing import Dict, Optional
from datetime import datetime, timezone

from .database import (
    init_database,
    insert_telemetry,
    fetch_batch,
    delete_records,
    check_and_evict_if_needed,
    get_record_count
)
from .cloud_publisher import CloudPublisher

logger = logging.getLogger(__name__)


class BufferManager:
    """
    Manages telemetry data routing through Fast-Path (RAM deque) or Slow-Path (SQLite).
    
    Per the Class Diagram:
    - Owns ram_queue (collections.deque)
    - Owns db_conn (SQLiteConnection)
    - Uses CloudPublisher (dependency injection)
    
    Per the Sequence Diagram:
    - Fast-Path: Enqueue → Publish → PUBACK → Delete
    - Slow-Path: INSERT → Commit
    """
    
    def __init__(self, config: Dict, cloud_publisher: CloudPublisher):
        """
        Initialize BufferManager.
        
        Args:
            config: Configuration dictionary
            cloud_publisher: CloudPublisher instance (dependency injection)
        """
        self.config = config
        self.cloud_publisher = cloud_publisher
        
        # Fast-Path: RAM queue (collections.deque)
        self.ram_queue: collections.deque = collections.deque(maxlen=None)  # No max size for now
        
        # Slow-Path: SQLite database connection
        db_path = config.get('database', {}).get('db_path', '/app/data/telemetry.db')
        self.db_conn = init_database(db_path)
        self.db_path = db_path
        
        # Batch size for retry logic
        self.batch_size = config.get('database', {}).get('batch_size', 50)
        
        # Background retry task
        self._retry_task: Optional[asyncio.Task] = None
        self._retry_lock = asyncio.Lock()
        self._retry_running = False
        
        logger.info("BufferManager initialized with RAM queue and SQLite connection")
    
    async def route_data(self, payload: Dict, network_status: bool) -> bool:
        """
        Route telemetry data based on network status.
        
        This implements the bifurcation logic from the Sequence Diagram:
        - If network_status == True: Fast-Path (RAM → Publish → Delete)
        - If network_status == False: Slow-Path (SQLite INSERT → Commit)
        
        Args:
            payload: Telemetry data dictionary
            network_status: True if network is online, False otherwise
            
        Returns:
            True if routing successful, False otherwise
        """
        try:
            if network_status:
                return await self._fast_path(payload)
            else:
                return await self._slow_path(payload)
        except Exception as e:
            logger.error(f"Error routing data: {e}", exc_info=True)
            return False
    
    async def _fast_path(self, payload: Dict) -> bool:
        """
        Fast-Path logic (Happy Path per Sequence Diagram).
        
        Flow:
        1. Add path_type: "fast"
        2. Publish to AWS IoT Core
        3. Wait for PUBACK
        4. Return success (data never persisted to disk)
        
        Args:
            payload: Telemetry data dictionary
            
        Returns:
            True if publish successful, False otherwise
        """
        # Add path_type field for analytics
        payload_with_path = payload.copy()
        payload_with_path['path_type'] = 'fast'
        
        try:
            # Publish to AWS IoT Core
            success = await self.cloud_publisher.publish(payload_with_path)
            
            if success:
                logger.debug(f"Fast-Path: Successfully published telemetry (deviceId: {payload.get('deviceId', 'unknown')})")
            else:
                # If publish fails in Fast-Path, we might want to fall back to Slow-Path
                logger.warning("Fast-Path publish failed, falling back to Slow-Path")
                return await self._slow_path(payload)
            
            return success
            
        except Exception as e:
            logger.error(f"Fast-Path error: {e}", exc_info=True)
            # Fall back to Slow-Path on error
            return await self._slow_path(payload)
    
    async def _slow_path(self, payload: Dict) -> bool:
        """
        Slow-Path logic (Sad Path per Sequence Diagram).
        
        Flow:
        1. Add path_type: "slow"
        2. Serialize payload to JSON
        3. Get UTC timestamp (ISO8601)
        4. INSERT into SQLite
        5. Check DB size, evict if needed
        6. Commit transaction
        
        Args:
            payload: Telemetry data dictionary
            
        Returns:
            True if insert successful, False otherwise
        """
        try:
            # Add path_type field for analytics
            payload_with_path = payload.copy()
            payload_with_path['path_type'] = 'slow'
            
            # Serialize to JSON
            payload_json = json.dumps(payload_with_path)
            
            # Get UTC timestamp in ISO8601 format
            timestamp_utc = datetime.now(timezone.utc).isoformat()
            
            # Check database size and evict if needed (before INSERT)
            check_and_evict_if_needed(self.db_conn, self.db_path)
            
            # INSERT into SQLite
            record_id = insert_telemetry(self.db_conn, payload_with_path, timestamp_utc)
            
            logger.info(f"Slow-Path: Inserted telemetry into SQLite (record ID: {record_id}, deviceId: {payload.get('deviceId', 'unknown')})")
            
            return True
            
        except Exception as e:
            logger.error(f"Slow-Path error: {e}", exc_info=True)
            return False
    
    async def flush_slow_path(self) -> None:
        """
        Background retry logic: Flush SQLite buffer when network comes back online.
        
        This method is triggered by NetworkMonitor status transition (OFF → ON).
        It runs in a separate asyncio task to avoid blocking the main sensor loop.
        
        Flow (per requirements):
        1. Fetch batch of 50 records (FIFO)
        2. If batch empty, break loop
        3. Publish batch to AWS (individual PUBACKs)
        4. Collect IDs of successfully published records
        5. Atomic DELETE those IDs from SQLite
        6. Continue until database is empty
        """
        # Prevent multiple concurrent flush operations
        async with self._retry_lock:
            if self._retry_running:
                logger.debug("Flush operation already running, skipping")
                return
            
            self._retry_running = True
        
        try:
            logger.info("Starting Slow-Path flush operation")
            
            total_flushed = 0
            
            while True:
                # Fetch batch of records (FIFO order)
                records = fetch_batch(self.db_conn, limit=self.batch_size)
                
                if not records:
                    logger.info("Slow-Path buffer is empty, flush complete")
                    break
                
                logger.info(f"Flushing batch of {len(records)} records from Slow-Path")
                
                # Prepare payloads for publishing
                payloads = [record['payload'] for record in records]
                
                # Publish batch and wait for individual PUBACKs
                publish_results = await self.cloud_publisher.publish_batch(payloads)
                
                # Collect IDs of successfully published records
                successfully_published_ids = [
                    records[i]['id']
                    for i, success in enumerate(publish_results)
                    if success
                ]
                
                failed_ids = [
                    records[i]['id']
                    for i, success in enumerate(publish_results)
                    if not success
                ]
                
                # Atomic DELETE successfully published records
                if successfully_published_ids:
                    deleted_count = delete_records(self.db_conn, successfully_published_ids)
                    total_flushed += deleted_count
                    logger.info(f"Deleted {deleted_count} successfully published records from SQLite")
                
                # Log failed publishes (they'll be retried in next flush)
                if failed_ids:
                    logger.warning(f"{len(failed_ids)} records failed to publish, will retry in next flush")
                
                # Small delay between batches to avoid overwhelming the network
                await asyncio.sleep(0.1)
            
            logger.info(f"Slow-Path flush complete. Total records flushed: {total_flushed}")
            
        except Exception as e:
            logger.error(f"Error during Slow-Path flush: {e}", exc_info=True)
        finally:
            async with self._retry_lock:
                self._retry_running = False
    
    async def start_background_flush(self) -> None:
        """
        Start background retry task (triggered by network status change).
        
        This creates an asyncio task for flush_slow_path() so it doesn't block
        the main sensor polling loop.
        """
        if self._retry_task and not self._retry_task.done():
            logger.debug("Background flush task already running")
            return
        
        self._retry_task = asyncio.create_task(self.flush_slow_path())
        logger.info("Background flush task started")
    
    def get_queue_size(self) -> int:
        """Get current RAM queue size."""
        return len(self.ram_queue)
    
    def get_db_record_count(self) -> int:
        """Get current SQLite buffer record count."""
        return get_record_count(self.db_conn)
    
    def close(self) -> None:
        """Close database connection and cleanup."""
        if self.db_conn:
            self.db_conn.close()
            logger.info("Database connection closed")

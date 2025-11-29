"""
NetworkMonitor: Monitors network connectivity and provides status for bifurcation logic.
"""

import asyncio
import logging
import subprocess
import threading
import time
from typing import Callable, Optional, Dict
from datetime import datetime, timezone

logger = logging.getLogger(__name__)


class NetworkMonitor:
    """
    Monitors network connectivity using OS-level checks and MQTT keep-alive pings.
    
    Provides cached status for fast reads and emits events on status transitions.
    """
    
    def __init__(self, config: Dict):
        """
        Initialize NetworkMonitor.
        
        Args:
            config: Configuration dictionary containing network settings
        """
        self.config = config
        self.check_interval = config.get('network', {}).get('check_interval_seconds', 5)
        self.ping_targets = config.get('network', {}).get('ping_targets', ['8.8.8.8', '1.1.1.1'])
        self.mqtt_endpoint = config.get('aws', {}).get('iot_endpoint', '')
        
        # Thread-safe status flag
        self._status_lock = threading.Lock()
        self._is_online = False  # Default to offline (fail-safe)
        self._last_check_time = 0
        
        # Callback for status transitions
        self._status_change_callback: Optional[Callable[[bool], None]] = None
        
        # Background task for periodic checks
        self._check_task: Optional[asyncio.Task] = None
        
        logger.info(f"NetworkMonitor initialized with check interval: {self.check_interval}s")
    
    async def start(self) -> None:
        """Start the background connectivity checking task."""
        self._check_task = asyncio.create_task(self._periodic_check())
        logger.info("NetworkMonitor background check task started")
    
    async def stop(self) -> None:
        """Stop the background connectivity checking task."""
        if self._check_task:
            self._check_task.cancel()
            try:
                await self._check_task
            except asyncio.CancelledError:
                pass
        logger.info("NetworkMonitor background check task stopped")
    
    async def check_connectivity(self) -> bool:
        """
        Check network connectivity (forced check, bypasses cache).
        
        Returns:
            True if network is online, False otherwise
        """
        is_online = await self._perform_connectivity_check()
        
        # Check for status transition
        old_status = self.get_status()
        if old_status != is_online:
            self._update_status(is_online)
            
            # Trigger callback on transition
            if self._status_change_callback:
                try:
                    self._status_change_callback(is_online)
                except Exception as e:
                    logger.error(f"Error in status change callback: {e}")
            
            logger.info(f"Network status changed: {old_status} → {is_online}")
        
        return is_online
    
    def get_status(self) -> bool:
        """
        Get cached network status (thread-safe, fast read).
        
        Returns:
            Current cached network status
        """
        with self._status_lock:
            return self._is_online
    
    def set_status_change_callback(self, callback: Callable[[bool], None]) -> None:
        """
        Register callback for network status transitions.
        
        Args:
            callback: Function to call when status changes (receives new status: bool)
        """
        self._status_change_callback = callback
        logger.info("Status change callback registered")
    
    def _update_status(self, is_online: bool) -> None:
        """Update cached status in a thread-safe manner."""
        with self._status_lock:
            self._is_online = is_online
            self._last_check_time = time.time()
    
    async def _periodic_check(self) -> None:
        """Background task that periodically checks connectivity."""
        while True:
            try:
                await asyncio.sleep(self.check_interval)
                await self.check_connectivity()
            except asyncio.CancelledError:
                break
            except Exception as e:
                logger.error(f"Error in periodic connectivity check: {e}")
    
    async def _perform_connectivity_check(self) -> bool:
        """
        Perform actual connectivity checks.
        
        Checks:
        1. OS-level ping to DNS servers
        2. MQTT keep-alive ping to AWS IoT Core endpoint
        
        Returns:
            True if any check succeeds, False otherwise (fail-safe)
        """
        # Check 1: Ping DNS servers
        ping_ok = await self._check_ping()
        
        # Check 2: MQTT endpoint reachability (if endpoint configured)
        mqtt_ok = True
        if self.mqtt_endpoint and not self.mqtt_endpoint.startswith('xxx'):
            mqtt_ok = await self._check_mqtt_endpoint()
        
        # Consider online if at least ping works (fail-safe: default to offline)
        is_online = ping_ok or (mqtt_ok if self.mqtt_endpoint and not self.mqtt_endpoint.startswith('xxx') else ping_ok)
        
        return is_online
    
    async def _check_ping(self) -> bool:
        """
        Check connectivity by pinging DNS servers.
        
        Returns:
            True if at least one ping succeeds
        """
        for target in self.ping_targets:
            try:
                # Use ping with timeout (non-blocking)
                proc = await asyncio.create_subprocess_exec(
                    'ping', '-c', '1', '-W', '2', target,
                    stdout=asyncio.subprocess.DEVNULL,
                    stderr=asyncio.subprocess.DEVNULL
                )
                returncode = await asyncio.wait_for(proc.wait(), timeout=3.0)
                
                if returncode == 0:
                    logger.debug(f"Ping to {target} succeeded")
                    return True
            except asyncio.TimeoutError:
                logger.debug(f"Ping to {target} timed out")
                continue
            except Exception as e:
                logger.debug(f"Ping to {target} failed: {e}")
                continue
        
        logger.debug("All ping checks failed")
        return False
    
    async def _check_mqtt_endpoint(self) -> bool:
        """
        Check if AWS IoT Core endpoint is reachable.
        
        This is a simplified check. In production, you might want to
        attempt an actual MQTT connection or use a proper health check.
        
        Returns:
            True if endpoint appears reachable
        """
        # For now, just try to resolve the hostname
        # In production, you might want to attempt a TCP connection to port 8883
        try:
            import socket
            
            # Extract hostname from endpoint (remove port if present)
            hostname = self.mqtt_endpoint.split(':')[0] if ':' in self.mqtt_endpoint else self.mqtt_endpoint
            
            # Try DNS resolution
            loop = asyncio.get_event_loop()
            await loop.getaddrinfo(hostname, 8883, family=socket.AF_INET)
            
            logger.debug(f"MQTT endpoint {hostname} is resolvable")
            return True
        except Exception as e:
            logger.debug(f"MQTT endpoint check failed: {e}")
            return False

"""
TelemetryOrchestrator: Top-level controller that owns all components and runs the main loop.
"""

import asyncio
import logging
import signal
from typing import Dict, Optional

from .sensor_manager import SensorManager
from .network_monitor import NetworkMonitor
from .cloud_publisher import CloudPublisher
from .buffer_manager import BufferManager

logger = logging.getLogger(__name__)


class TelemetryOrchestrator:
    """Top-level orchestrator that coordinates all telemetry components."""
    
    def __init__(self, config: Dict):
        """Initialize TelemetryOrchestrator and all owned components."""
        self.config = config
        self.running = False
        
        self.sensor_manager: Optional[SensorManager] = None
        self.network_monitor: Optional[NetworkMonitor] = None
        self.buffer_manager: Optional[BufferManager] = None
        
        self._setup_signal_handlers()
        logger.info("TelemetryOrchestrator initialized")
    
    def _setup_components(self) -> None:
        """Initialize all owned components per Class Diagram hierarchy."""
        logger.info("Setting up components...")
        
        self.sensor_manager = SensorManager(self.config)
        logger.info("SensorManager initialized")
        
        self.network_monitor = NetworkMonitor(self.config)
        logger.info("NetworkMonitor initialized")
        
        cloud_publisher = CloudPublisher(self.config)
        logger.info("CloudPublisher initialized")
        
        self.buffer_manager = BufferManager(self.config, cloud_publisher)
        logger.info("BufferManager initialized")
        
        self._setup_retry_trigger()
        logger.info("All components initialized successfully")
    
    def _setup_retry_trigger(self) -> None:
        """Register callback for network status transitions."""
        def on_network_status_change(is_online: bool):
            if is_online:
                logger.info("Network came online, triggering Slow-Path flush")
                asyncio.create_task(self.buffer_manager.start_background_flush())
            else:
                logger.info("Network went offline, Slow-Path will be used")
        
        self.network_monitor.set_status_change_callback(on_network_status_change)
        logger.info("Retry trigger callback registered")
    
    async def run(self) -> None:
        """Main execution loop implementing the Sequence Diagram flow."""
        self._setup_components()
        
        await self.network_monitor.start()
        
        cloud_publisher = self.buffer_manager.cloud_publisher
        await cloud_publisher.connect()
        
        initial_status = await self.network_monitor.check_connectivity()
        logger.info(f"Initial network status: {'ONLINE' if initial_status else 'OFFLINE'}")
        
        self.running = True
        logger.info("Starting main telemetry loop (2-second intervals)")
        
        try:
            while self.running:
                loop_start_time = asyncio.get_event_loop().time()
                
                try:
                    data_packet = await self.sensor_manager.poll_sensors()
                    logger.debug(f"Polled sensors: deviceId={data_packet.get('deviceId', 'unknown')}")
                    
                    network_status = self.network_monitor.get_status()
                    asyncio.create_task(self.network_monitor.check_connectivity())
                    
                    route_success = await self.buffer_manager.route_data(data_packet, network_status)
                    
                    if route_success:
                        path_type = "Fast-Path" if network_status else "Slow-Path"
                        logger.debug(f"Data routed successfully via {path_type}")
                    else:
                        logger.warning("Data routing failed")
                    
                    db_count = self.buffer_manager.get_db_record_count()
                    if db_count > 0:
                        logger.info(f"SQLite buffer has {db_count} records pending")
                    
                except Exception as e:
                    logger.error(f"Error in main loop iteration: {e}", exc_info=True)
                
                loop_elapsed = asyncio.get_event_loop().time() - loop_start_time
                sleep_time = max(0, 2.0 - loop_elapsed)
                
                if sleep_time > 0:
                    await asyncio.sleep(sleep_time)
                else:
                    logger.warning(f"Loop iteration took {loop_elapsed:.2f}s, exceeding 2.0s interval")
        
        except asyncio.CancelledError:
            logger.info("Main loop cancelled")
        finally:
            await self.shutdown()
    
    async def shutdown(self) -> None:
        """Graceful shutdown: close connections, flush queues, stop components."""
        logger.info("Initiating graceful shutdown...")
        self.running = False
        
        try:
            if self.network_monitor:
                await self.network_monitor.stop()
            
            if self.buffer_manager and self.buffer_manager.cloud_publisher:
                await self.buffer_manager.cloud_publisher.disconnect()
            
            if self.buffer_manager:
                self.buffer_manager.close()
            
            logger.info("Shutdown complete")
        
        except Exception as e:
            logger.error(f"Error during shutdown: {e}", exc_info=True)
    
    def _setup_signal_handlers(self) -> None:
        """Setup signal handlers for graceful shutdown."""
        def signal_handler(signum, frame):
            logger.info(f"Received signal {signum}, initiating shutdown...")
            self.running = False
            loop = asyncio.get_event_loop()
            for task in asyncio.all_tasks(loop):
                task.cancel()
        
        signal.signal(signal.SIGINT, signal_handler)
        signal.signal(signal.SIGTERM, signal_handler)

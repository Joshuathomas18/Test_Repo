"""
SensorManager: Polls hardware sensors every 2 seconds and returns normalized telemetry data.
"""

import asyncio
import logging
import time
from typing import Dict, Optional
from datetime import datetime, timezone

logger = logging.getLogger(__name__)


class SensorManager:
    """
    Manages sensor polling with hard-lock 2-second intervals.
    
    Initially returns dummy/mock data. Can be extended to interface with
    actual GPIO/I2C hardware sensors via Docker runtime mapping.
    """
    
    def __init__(self, config: Dict):
        """
        Initialize SensorManager.
        
        Args:
            config: Configuration dictionary containing sensor settings
        """
        self.config = config
        self.poll_interval = config.get('sensors', {}).get('poll_interval_seconds', 2.0)
        self.device_id = config.get('device', {}).get('device_id', 'nvidia-jetson-001')
        
        logger.info(f"SensorManager initialized with poll interval: {self.poll_interval}s")
    
    async def poll_sensors(self) -> Dict:
        """
        Poll sensors and return normalized telemetry data.
        
        This method implements a hard-lock polling mechanism. It will always
        take approximately 2 seconds to complete (accounting for processing time).
        
        Returns:
            Normalized dictionary with deviceId, timestamp, and metrics
        """
        start_time = time.time()
        
        # Simulate sensor reading (replace with actual GPIO/I2C access)
        sensor_data = self._read_sensor_data()
        
        # Ensure we wait the full poll interval
        elapsed = time.time() - start_time
        sleep_time = max(0, self.poll_interval - elapsed)
        
        if sleep_time > 0:
            await asyncio.sleep(sleep_time)
        
        # Return normalized data structure
        return {
            "deviceId": self.device_id,
            "timestamp": int(time.time()),
            "metrics": sensor_data
        }
    
    def _read_sensor_data(self) -> Dict:
        """
        Read sensor data from hardware.
        
        Currently returns dummy data. In production, this would interface with
        GPIO/I2C buses mapped via Docker runtime.
        
        Returns:
            Dictionary containing sensor metric values
        """
        # TODO: Replace with actual sensor reading
        # Example: I2C temperature sensor, GPIO pins, etc.
        
        import random
        
        return {
            "temperature_c": round(random.uniform(35.0, 55.0), 1),
            "gpu_load_pct": round(random.uniform(10.0, 80.0), 1),
            # Add more sensor metrics as needed
        }

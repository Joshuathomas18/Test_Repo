"""
CloudPublisher: Publishes telemetry data to AWS IoT Core via MQTT with QoS Level 1.
"""

import asyncio
import json
import logging
from typing import Dict, List, Optional

try:
    from awsiot import mqtt_connection_builder
    from awscrt import mqtt
    AWS_IOT_SDK_AVAILABLE = True
except ImportError:
    AWS_IOT_SDK_AVAILABLE = False

logger = logging.getLogger(__name__)


class CloudPublisher:
    """
    Publishes telemetry data to AWS IoT Core using MQTT over TLS 1.2.
    
    Implements QoS Level 1 (At least once delivery) and waits for PUBACK
    before returning success. The AWS IoT SDK handles PUBACK internally.
    """
    
    def __init__(self, config: Dict):
        """
        Initialize CloudPublisher with AWS IoT configuration.
        
        Args:
            config: Configuration dictionary containing AWS IoT settings
        """
        self.config = config
        aws_config = config.get('aws', {})
        
        self.endpoint = aws_config.get('iot_endpoint', '')
        self.cert_path = aws_config.get('cert_path', '')
        self.key_path = aws_config.get('key_path', '')
        self.ca_path = aws_config.get('ca_path', '')
        self.device_id = config.get('device', {}).get('device_id', 'nvidia-jetson-001')
        self.customer_id = config.get('device', {}).get('customer_id', 'customer-123')
        
        # Build topic from template
        topic_template = aws_config.get('topic_template', 'krop/telemetry/{customer_id}/{device_id}/sensors')
        self.topic = topic_template.format(
            customer_id=self.customer_id,
            device_id=self.device_id
        )
        
        self.mqtt_connection: Optional[object] = None
        self._connected = False
        self._connection_lock = asyncio.Lock()
        
        logger.info(f"CloudPublisher initialized for topic: {self.topic}")
        
        if not AWS_IOT_SDK_AVAILABLE:
            logger.warning("AWS IoT SDK not available. Using mock publisher for testing.")
    
    async def connect(self) -> bool:
        """
        Establish MQTT connection to AWS IoT Core.
        
        Returns:
            True if connection successful, False otherwise
        """
        if not AWS_IOT_SDK_AVAILABLE:
            logger.warning("AWS IoT SDK not available. Using mock connection.")
            self._connected = True
            return True
        
        async with self._connection_lock:
            if self._connected:
                return True
            
            try:
                # Load certificates
                with open(self.ca_path, 'rb') as f:
                    ca_cert = f.read()
                
                with open(self.cert_path, 'rb') as f:
                    cert = f.read()
                
                with open(self.key_path, 'rb') as f:
                    key = f.read()
                
                # Build MQTT connection
                self.mqtt_connection = mqtt_connection_builder.mtls_from_bytes(
                    endpoint=self.endpoint,
                    cert_bytes=cert,
                    pri_key_bytes=key,
                    ca_bytes=ca_cert,
                    client_id=self.device_id,
                    clean_session=False,
                    keep_alive_secs=60,
                    http_proxy_options=None,
                    on_connection_interrupted=self._on_connection_interrupted,
                    on_connection_resumed=self._on_connection_resumed,
                )
                
                # Connect
                connect_future = self.mqtt_connection.connect()
                await asyncio.wrap_future(connect_future)
                
                self._connected = True
                logger.info(f"Connected to AWS IoT Core endpoint: {self.endpoint}")
                
                return True
                
            except Exception as e:
                logger.error(f"Failed to connect to AWS IoT Core: {e}")
                self._connected = False
                return False
    
    async def disconnect(self) -> None:
        """Disconnect from AWS IoT Core."""
        async with self._connection_lock:
            if self.mqtt_connection and self._connected:
                try:
                    disconnect_future = self.mqtt_connection.disconnect()
                    await asyncio.wrap_future(disconnect_future)
                except Exception as e:
                    logger.error(f"Error during disconnect: {e}")
                finally:
                    self._connected = False
                    logger.info("Disconnected from AWS IoT Core")
    
    async def publish(self, payload: Dict, timeout: float = 30.0) -> bool:
        """
        Publish a single telemetry payload and wait for PUBACK.
        
        The AWS IoT SDK handles PUBACK internally for QoS Level 1.
        The publish future completes when PUBACK is received.
        
        Args:
            payload: Telemetry data dictionary
            timeout: Maximum time to wait for PUBACK (seconds)
            
        Returns:
            True if PUBACK received, False otherwise
        """
        if not self._connected:
            if not await self.connect():
                return False
        
        # Ensure payload has required fields
        if 'path_type' not in payload:
            payload['path_type'] = 'fast'  # Default, can be overridden
        
        try:
            # Serialize payload
            message_json = json.dumps(payload)
            
            if not AWS_IOT_SDK_AVAILABLE:
                # Mock mode for testing
                logger.debug(f"[MOCK] Publishing to {self.topic}: {message_json}")
                await asyncio.sleep(0.1)  # Simulate network delay
                return True
            
            # Publish with QoS Level 1
            # The AWS IoT SDK handles PUBACK internally for QoS 1
            # The future completes when PUBACK is received
            publish_future = self.mqtt_connection.publish(
                topic=self.topic,
                payload=message_json,
                qos=mqtt.QoS.AT_LEAST_ONCE
            )
            
            # Wait for publish to complete (includes PUBACK for QoS 1)
            try:
                await asyncio.wait_for(asyncio.wrap_future(publish_future), timeout=timeout)
                logger.debug("Message published successfully with PUBACK confirmation")
                return True
            except asyncio.TimeoutError:
                logger.error(f"Timeout waiting for publish confirmation (PUBACK)")
                return False
                
        except Exception as e:
            logger.error(f"Error publishing message: {e}")
            return False
    
    async def publish_batch(self, payloads: List[Dict], timeout: float = 30.0) -> List[bool]:
        """
        Publish multiple payloads and wait for individual PUBACKs.
        
        Args:
            payloads: List of telemetry data dictionaries
            timeout: Maximum time to wait for each PUBACK (seconds)
            
        Returns:
            List of booleans indicating success for each payload
        """
        results = []
        
        for payload in payloads:
            success = await self.publish(payload, timeout=timeout)
            results.append(success)
        
        return results
    
    def _on_connection_interrupted(self, connection, error, **kwargs):
        """Handle connection interruption."""
        logger.warning(f"AWS IoT connection interrupted: {error}")
        self._connected = False
    
    def _on_connection_resumed(self, connection, return_code, session_present, **kwargs):
        """Handle connection resumption."""
        logger.info(f"AWS IoT connection resumed. Session present: {session_present}")
        self._connected = True
    
    def is_connected(self) -> bool:
        """Check if currently connected to AWS IoT Core."""
        return self._connected
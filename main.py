#!/usr/bin/env python3
"""
Main entry point for Krop.AI Telemetry Agent.

Initializes the TelemetryOrchestrator and runs the main loop.
"""

import asyncio
import logging
import os
import sys
import yaml
from pathlib import Path

# Add src directory to Python path
sys.path.insert(0, os.path.join(os.path.dirname(__file__), 'src'))

from src.orchestrator import TelemetryOrchestrator


def setup_logging(config: dict) -> None:
    """
    Configure structured logging.
    
    Args:
        config: Configuration dictionary
    """
    log_config = config.get('logging', {})
    log_level = log_config.get('level', 'INFO')
    log_format = log_config.get('format', 'json')
    
    # Configure logging level
    numeric_level = getattr(logging, log_level.upper(), logging.INFO)
    
    # Configure format
    if log_format == 'json':
        # Structured logging format
        logging.basicConfig(
            level=numeric_level,
            format='{"timestamp": "%(asctime)s", "level": "%(levelname)s", "logger": "%(name)s", "message": "%(message)s"}',
            datefmt='%Y-%m-%dT%H:%M:%S%z'
        )
    else:
        # Standard format
        logging.basicConfig(
            level=numeric_level,
            format='%(asctime)s - %(name)s - %(levelname)s - %(message)s',
            datefmt='%Y-%m-%d %H:%M:%S'
        )
    
    logger = logging.getLogger(__name__)
    logger.info(f"Logging configured: level={log_level}, format={log_format}")


def load_config(config_path: str = '/app/config/config.yaml') -> dict:
    """
    Load configuration from YAML file.
    
    Args:
        config_path: Path to configuration file
        
    Returns:
        Configuration dictionary
    """
    try:
        with open(config_path, 'r') as f:
            config = yaml.safe_load(f)
        
        logger = logging.getLogger(__name__)
        logger.info(f"Configuration loaded from {config_path}")
        return config
    
    except FileNotFoundError:
        print(f"ERROR: Configuration file not found: {config_path}")
        sys.exit(1)
    except yaml.YAMLError as e:
        print(f"ERROR: Failed to parse configuration file: {e}")
        sys.exit(1)
    except Exception as e:
        print(f"ERROR: Failed to load configuration: {e}")
        sys.exit(1)


async def main():
    """Main async entry point."""
    # Load configuration
    config = load_config()
    
    # Setup logging
    setup_logging(config)
    
    logger = logging.getLogger(__name__)
    logger.info("Starting Krop.AI Telemetry Agent")
    
    # Create orchestrator
    orchestrator = TelemetryOrchestrator(config)
    
    try:
        # Run main loop
        await orchestrator.run()
    except KeyboardInterrupt:
        logger.info("Received keyboard interrupt")
    except Exception as e:
        logger.error(f"Fatal error: {e}", exc_info=True)
        sys.exit(1)
    finally:
        logger.info("Application exiting")


if __name__ == '__main__':
    # Run the async main function
    asyncio.run(main())

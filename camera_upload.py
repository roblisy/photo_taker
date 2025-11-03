#!/usr/bin/env python3
"""
Raspberry Pi Camera Upload System - Service Compatible
Takes photos every minute and uploads to RAID array when available
"""

import asyncio
import contextlib
import logging
import signal
import sys
import os
import subprocess
import socket
import shutil
import time
from datetime import datetime
from pathlib import Path
from logging.handlers import RotatingFileHandler


def is_service_mode():
    """Detect if running as a systemd service or without terminal"""
    return (
        not sys.stdin.isatty() or 
        os.getenv('SYSTEMD_EXEC_PID') is not None or
        os.getenv('INVOCATION_ID') is not None
    )


@contextlib.contextmanager
def terminal_raw_mode():
    """Context manager for safe terminal raw mode - skip if no terminal"""
    if is_service_mode():
        # Running as service or without terminal - skip terminal setup
        yield
        return
        
    try:
        # If terminal setup fails, just continue without raw mode
        yield
    except Exception:
        yield


class GPhoto2Camera:
    """gphoto2 camera implementation"""
    
    def __init__(self, timeout=10):
        self.timeout = timeout
    
    async def is_available(self):
        """Check if camera is available via gphoto2"""
        try:
            proc = await asyncio.create_subprocess_exec(
                "gphoto2", "--auto-detect",
                stdout=asyncio.subprocess.PIPE,
                stderr=asyncio.subprocess.PIPE
            )
            stdout, _ = await asyncio.wait_for(proc.communicate(), timeout=self.timeout)
            return proc.returncode == 0 and b"usb:" in stdout.lower()
        except (asyncio.TimeoutError, FileNotFoundError):
            return False
    
    async def capture_photo(self, filepath):
        """Capture photo using gphoto2"""
        try:
            proc = await asyncio.create_subprocess_exec(
                "gphoto2", "--capture-image-and-download",
                "--filename", str(filepath),
                stdout=asyncio.subprocess.PIPE,
                stderr=asyncio.subprocess.PIPE
            )
            _, stderr = await asyncio.wait_for(proc.communicate(), timeout=self.timeout)
            
            if proc.returncode == 0 and filepath.exists():
                return True
            else:
                logging.error(f"Photo capture failed: {stderr.decode()}")
                return False
                
        except asyncio.TimeoutError:
            logging.error("Photo capture timed out")
            return False


class SSHNetwork:
    """SSH-based network operations"""
    
    def __init__(self, timeout=5):
        self.timeout = timeout
    
    async def is_host_reachable(self, hostname):
        """Check if host is reachable via ping"""
        try:
            proc = await asyncio.create_subprocess_exec(
                "ping", "-c", "1", "-W", str(self.timeout), hostname,
                stdout=asyncio.subprocess.DEVNULL,
                stderr=asyncio.subprocess.DEVNULL
            )
            await asyncio.wait_for(proc.communicate(), timeout=self.timeout + 2)
            return proc.returncode == 0
        except asyncio.TimeoutError:
            return False
    
    async def can_upload_to_path(self, hostname, path):
        """Check if remote path is writable via SSH"""
        try:
            proc = await asyncio.create_subprocess_exec(
                "ssh", "-o", "ConnectTimeout=3", "-o", "BatchMode=yes",
                hostname, f"test -d {path} && test -w {path}",
                stdout=asyncio.subprocess.PIPE,
                stderr=asyncio.subprocess.PIPE
            )
            await asyncio.wait_for(proc.communicate(), timeout=self.timeout)
            return proc.returncode == 0
        except asyncio.TimeoutError:
            return False
    
    async def upload_file(self, local_path, hostname, remote_path):
        """Upload file via SCP"""
        try:
            remote_target = f"{hostname}:{remote_path}/{local_path.name}"
            proc = await asyncio.create_subprocess_exec(
                "scp", "-o", "ConnectTimeout=5", str(local_path), remote_target,
                stdout=asyncio.subprocess.PIPE,
                stderr=asyncio.subprocess.PIPE
            )
            _, stderr = await asyncio.wait_for(proc.communicate(), timeout=30)
            
            if proc.returncode == 0:
                local_path.unlink()  # Remove local file after successful upload
                return True
            else:
                logging.error(f"Upload failed: {stderr.decode()}")
                return False
                
        except asyncio.TimeoutError:
            logging.error("Upload timed out")
            return False


class PhotoManager:
    """Manages photo storage and transfer operations"""
    
    def __init__(self, cache_dir, network, raid_hostname, raid_mount_point):
        self.cache_dir = Path(cache_dir)
        self.network = network
        self.raid_hostname = raid_hostname
        self.raid_mount_point = raid_mount_point
        self.cache_dir.mkdir(exist_ok=True)
    
    def generate_filename(self):
        """Generate timestamped filename"""
        timestamp = datetime.now().strftime("%Y-%m-%d_%H-%M-%S")
        return f"{timestamp}.jpg"
    
    def get_cached_photos(self):
        """Get list of cached photos sorted by name (chronological)"""
        return sorted(self.cache_dir.glob("*.jpg"))
    
    async def sync_cached_photos(self):
        """Sync cached photos to remote. Returns (uploaded, failed) counts"""
        cached_photos = self.get_cached_photos()
        if not cached_photos:
            return 0, 0
        
        uploaded, failed = 0, 0
        
        for photo in cached_photos:
            try:
                if await self.network.upload_file(
                    photo, self.raid_hostname, self.raid_mount_point
                ):
                    uploaded += 1
                else:
                    failed += 1
                    break  # Stop on first failure (likely connection issue)
            except Exception as e:
                logging.error(f"Error syncing {photo.name}: {e}")
                failed += 1
                break
        
        return uploaded, failed


class InputHandler:
    """Handles user input in a safe, non-blocking way"""
    
    def __init__(self):
        self.escape_pressed = False
        self.service_mode = is_service_mode()
    
    async def check_escape_key(self):
        """Check for escape key press without blocking - disabled in service mode"""
        if self.service_mode:
            return False  # No escape key checking in service mode
            
        if self.escape_pressed:
            return True
            
        try:
            import select
            if select.select([sys.stdin], [], [], 0) == ([sys.stdin], [], []):
                char = sys.stdin.read(1)
                if ord(char) == 27:  # ESC key
                    self.escape_pressed = True
                    return True
                # Consume any additional input
                while select.select([sys.stdin], [], [], 0) == ([sys.stdin], [], []):
                    sys.stdin.read(1)
        except Exception:
            pass  # If input checking fails, just continue
        
        return False


class CameraUploadSystem:
    """Main application coordinator"""
    
    def __init__(self):
        # Configuration
        self.raid_hostname = "raidarray"
        self.raid_mount_point = "/mnt/raid"
        self.capture_interval = 60
        self.camera_timeout = 10
        self.network_timeout = 5
        
        # Create components
        self.camera = GPhoto2Camera(timeout=self.camera_timeout)
        self.network = SSHNetwork(timeout=self.network_timeout)
        self.photo_manager = PhotoManager(
            "cached_storage", self.network, self.raid_hostname, self.raid_mount_point
        )
        self.input_handler = InputHandler()
        self.running = False
        
        # Setup logging
        self._setup_logging()
        
        # Setup signal handlers
        signal.signal(signal.SIGINT, self._signal_handler)
        signal.signal(signal.SIGTERM, self._signal_handler)
    
    def _setup_logging(self):
        """Setup rotating file logger"""
        log_file = "camera_upload.log"
        max_bytes = 5 * 1024 * 1024  # 5MB
        
        file_handler = RotatingFileHandler(
            log_file, maxBytes=max_bytes, backupCount=3
        )
        console_handler = logging.StreamHandler(sys.stdout)
        
        formatter = logging.Formatter('%(asctime)s - %(levelname)s - %(message)s')
        file_handler.setFormatter(formatter)
        console_handler.setFormatter(formatter)
        
        logging.basicConfig(
            level=logging.INFO,
            handlers=[file_handler, console_handler]
        )
        
        self.logger = logging.getLogger(__name__)
    
    def _signal_handler(self, signum, frame):
        """Handle shutdown signals"""
        self.logger.info(f"Received signal {signum}, shutting down...")
        self.running = False
    
    async def _wait_with_escape_check(self, duration):
        """Wait for duration seconds while checking for escape key (disabled in service mode)"""
        if self.input_handler.service_mode:
            # In service mode, just sleep normally
            await asyncio.sleep(duration)
            return
            
        # Interactive mode - check for escape key
        for _ in range(duration):
            if await self.input_handler.check_escape_key():
                self.running = False
                return
            await asyncio.sleep(1)
    
    async def _capture_and_handle_photo(self):
        """Capture photo and handle upload/caching"""
        filename = self.photo_manager.generate_filename()
        
        # Check if RAID is available
        raid_available = (
            await self.network.is_host_reachable(self.raid_hostname) and
            await self.network.can_upload_to_path(
                self.raid_hostname, self.raid_mount_point
            )
        )
        
        if raid_available:
            # Sync cached photos first
            cached_count = len(self.photo_manager.get_cached_photos())
            if cached_count > 0:
                uploaded, failed = await self.photo_manager.sync_cached_photos()
                if uploaded > 0:
                    self.logger.info(f"Synced {uploaded} cached photos")
            
            # Capture directly to temp location for immediate upload
            temp_path = Path(f"/tmp/{filename}")
            if await self.camera.capture_photo(temp_path):
                if await self.network.upload_file(
                    temp_path, self.raid_hostname, self.raid_mount_point
                ):
                    self.logger.info(f"Photo uploaded: {filename}")
                    return True
                else:
                    # Upload failed, move to cache
                    cache_path = self.photo_manager.cache_dir / filename
                    shutil.move(str(temp_path), str(cache_path))
                    self.logger.warning(f"Upload failed, cached: {filename}")
                    return True
        else:
            # RAID offline, capture to cache
            cache_path = self.photo_manager.cache_dir / filename
            if await self.camera.capture_photo(cache_path):
                cached_count = len(self.photo_manager.get_cached_photos())
                self.logger.info(f"RAID offline, cached: {filename} (total: {cached_count})")
                return True
        
        return False
    
    async def run(self):
        """Main application loop"""
        self.logger.info("Starting camera upload system")
        
        if not self.input_handler.service_mode:
            self.logger.info("Press ESC key or Ctrl+C to stop")
        else:
            self.logger.info("Running in service mode - use systemctl to control")
        
        # Check initial camera availability
        if not await self.camera.is_available():
            self.logger.error("No camera detected at startup")
            return
        
        self.running = True
        capture_count = 0
        
        try:
            with terminal_raw_mode():
                while self.running:
                    # Check for escape key (only in interactive mode)
                    if not self.input_handler.service_mode and await self.input_handler.check_escape_key():
                        break
                    
                    # Check camera availability
                    if not await self.camera.is_available():
                        self.logger.warning("Camera not available")
                        await self._wait_with_escape_check(self.capture_interval)
                        continue
                    
                    # Capture and handle photo
                    if await self._capture_and_handle_photo():
                        capture_count += 1
                    
                    # Log status periodically
                    if capture_count > 0 and capture_count % 10 == 0:
                        cached_count = len(self.photo_manager.get_cached_photos())
                        self.logger.info(f"Status: {capture_count} captured, {cached_count} cached")
                    
                    # Wait for next capture
                    await self._wait_with_escape_check(self.capture_interval)
                    
        except Exception as e:
            self.logger.error(f"Unexpected error: {e}")
            # In service mode, we want to exit on unexpected errors
            if self.input_handler.service_mode:
                raise
        finally:
            # Final sync attempt
            cached_count = len(self.photo_manager.get_cached_photos())
            if cached_count > 0:
                self.logger.info("Attempting final sync...")
                if (await self.network.is_host_reachable(self.raid_hostname) and
                    await self.network.can_upload_to_path(
                        self.raid_hostname, self.raid_mount_point
                    )):
                    uploaded, _ = await self.photo_manager.sync_cached_photos()
                    if uploaded > 0:
                        self.logger.info(f"Final sync: {uploaded} photos uploaded")
            
            self.logger.info("Camera upload system stopped")


async def main():
    """Application entry point with detailed error logging"""
    try:
        service_mode = is_service_mode()
        
        if not service_mode:
            print("Raspberry Pi Camera Upload System")
            print("Press ESC key or Ctrl+C to stop")
            print()
        
        # Create and run application
        app = CameraUploadSystem()
        await app.run()
        
    except Exception as e:
        logging.error(f"Error in main(): {e}")
        import traceback
        logging.error(f"Traceback: {traceback.format_exc()}")
        raise


if __name__ == "__main__":
    try:
        asyncio.run(main())
    except KeyboardInterrupt:
        if not is_service_mode():
            print("\nShutdown complete")
    except Exception as e:
        logging.error(f"Fatal error: {e}")
        sys.exit(1)

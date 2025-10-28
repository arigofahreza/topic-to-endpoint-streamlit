from minio import Minio
from minio.error import S3Error
import io
import os
import logging
from typing import List, Dict, Optional, Tuple
from datetime import datetime
from pathlib import Path

logger = logging.getLogger(__name__)

class MinIOUtils:
    """Utility class for MinIO operations"""
    
    def __init__(self, config: Dict):
        """Initialize with MinIO configuration"""
        self.config = config
        self.client = Minio(
            endpoint=config['endpoint'],
            access_key=config['access_key'],
            secret_key=config['secret_key']
        )
        self.bucket_name = config.get('bucket_name', 'kafka-data')
    
    def test_connection(self) -> Tuple[bool, str]:
        """Test MinIO connection"""
        try:
            # Try to list buckets
            buckets = self.client.list_buckets()
            return True, f"Connection successful! Found {len(buckets)} buckets."
        except S3Error as e:
            return False, f"MinIO error: {e}"
        except Exception as e:
            return False, f"Connection failed: {str(e)}"
    
    def ensure_bucket_exists(self) -> bool:
        """Ensure the bucket exists, create if it doesn't"""
        try:
            if not self.client.bucket_exists(self.bucket_name):
                self.client.make_bucket(self.bucket_name)
                logger.info(f"Created bucket: {self.bucket_name}")
            return True
        except Exception as e:
            logger.error(f"Error ensuring bucket exists: {e}")
            return False
    
    def upload_file(self, file_path: Path, object_name: Optional[str] = None) -> Tuple[bool, str]:
        """Upload a file to MinIO"""
        if not object_name:
            object_name = os.path.basename(file_path)
        
        try:
            if not self.ensure_bucket_exists():
                return False, "Failed to ensure bucket exists"
            
            # Add timestamp prefix to avoid naming conflicts
            timestamp = datetime.now().strftime('%Y%m%d_%H%M%S')
            object_name = f"{timestamp}_{object_name}"
            
            self.client.fput_object(
                bucket_name=self.bucket_name,
                object_name=object_name,
                file_path=file_path.as_posix()
            )
            return True, f"Successfully uploaded {object_name}"
        except Exception as e:
            return False, f"Upload failed: {str(e)}"
    
    def upload_data(self, data: bytes, object_name: str, content_type: str = 'application/octet-stream') -> Tuple[bool, str]:
        """Upload data directly to MinIO"""
        try:
            if not self.ensure_bucket_exists():
                return False, "Failed to ensure bucket exists"
            
            # Add timestamp prefix
            timestamp = datetime.now().strftime('%Y%m%d_%H%M%S')
            object_name = f"{timestamp}_{object_name}"
            
            data_stream = io.BytesIO(data)
            
            self.client.put_object(
                bucket_name=self.bucket_name,
                object_name=object_name,
                data=data_stream,
                length=len(data),
                content_type=content_type
            )
            return True, f"Successfully uploaded {object_name}"
        except Exception as e:
            return False, f"Upload failed: {str(e)}"
    
    def list_files(self, prefix: Optional[str] = None, file_extension: Optional[str] = None) -> List[Dict]:
        """List files in the bucket"""
        try:
            if not self.client.bucket_exists(self.bucket_name):
                return []
            
            objects = self.client.list_objects(
                bucket_name=self.bucket_name,
                prefix=prefix,
                recursive=True
            )
            
            files = []
            for obj in objects:
                if file_extension and not obj.object_name.endswith(file_extension):
                    continue
                
                files.append({
                    'name': obj.object_name,
                    'size': obj.size,
                    'last_modified': obj.last_modified,
                    'etag': obj.etag
                })
            
            # Sort by last modified date (newest first)
            files.sort(key=lambda x: x['last_modified'], reverse=True)
            return files
            
        except Exception as e:
            logger.error(f"Error listing files: {e}")
            return []
    
    def download_file(self, object_name: str, file_path: str) -> Tuple[bool, str]:
        """Download a file from MinIO"""
        try:
            self.client.fget_object(
                bucket_name=self.bucket_name,
                object_name=object_name,
                file_path=file_path
            )
            return True, f"Successfully downloaded {object_name}"
        except Exception as e:
            return False, f"Download failed: {str(e)}"
    
    def download_data(self, object_name: str) -> Tuple[bool, bytes, str]:
        """Download file data directly from MinIO"""
        try:
            response = self.client.get_object(
                bucket_name=self.bucket_name,
                object_name=object_name
            )
            data = response.read()
            response.close()
            return True, data, f"Successfully downloaded {object_name}"
        except Exception as e:
            return False, b'', f"Download failed: {str(e)}"
    
    def delete_file(self, object_name: str) -> Tuple[bool, str]:
        """Delete a file from MinIO"""
        try:
            self.client.remove_object(
                bucket_name=self.bucket_name,
                object_name=object_name
            )
            return True, f"Successfully deleted {object_name}"
        except Exception as e:
            return False, f"Delete failed: {str(e)}"
    
    def get_file_info(self, object_name: str) -> Optional[Dict]:
        """Get information about a specific file"""
        try:
            stat = self.client.stat_object(
                bucket_name=self.bucket_name,
                object_name=object_name
            )
            return {
                'name': object_name,
                'size': stat.size,
                'last_modified': stat.last_modified,
                'etag': stat.etag,
                'content_type': stat.content_type
            }
        except Exception as e:
            logger.error(f"Error getting file info for {object_name}: {e}")
            return None
    
    def get_presigned_url(self, object_name: str, expires_days: int = 1) -> Optional[str]:
        """Get a presigned URL for file access"""
        try:
            from datetime import timedelta
            
            url = self.client.presigned_get_object(
                bucket_name=self.bucket_name,
                object_name=object_name,
                expires=timedelta(days=expires_days)
            )
            return url
        except Exception as e:
            logger.error(f"Error generating presigned URL for {object_name}: {e}")
            return None
    
    @staticmethod
    def format_file_size(size_bytes: int) -> str:
        """Format file size in human readable format"""
        if size_bytes == 0:
            return "0 B"
        
        size_names = ["B", "KB", "MB", "GB", "TB"]
        i = 0
        while size_bytes >= 1024 and i < len(size_names) - 1:
            size_bytes /= 1024.0
            i += 1
        
        return f"{size_bytes:.1f} {size_names[i]}"
import os
from dotenv import load_dotenv

# Load environment variables
load_dotenv()

class Config:
    """Configuration class for the application"""
    
    # Kafka Configuration
    KAFKA_BOOTSTRAP_SERVERS = os.getenv('KAFKA_BOOTSTRAP_SERVERS', 'localhost:9092')
    
    # MinIO Configuration
    MINIO_ENDPOINT = os.getenv('MINIO_ENDPOINT', 'localhost:9000')
    MINIO_ACCESS_KEY = os.getenv('MINIO_ACCESS_KEY', 'minioadmin')
    MINIO_SECRET_KEY = os.getenv('MINIO_SECRET_KEY', 'minioadmin')
    MINIO_BUCKET_NAME = os.getenv('MINIO_BUCKET_NAME', 'kafka-data')
    
    # App Configuration
    TEMP_DIR = os.getenv('TEMP_DIR', './temp')
    DEFAULT_OUTPUT_FORMAT = os.getenv('DEFAULT_OUTPUT_FORMAT', 'parquet')
    
    @classmethod
    def get_kafka_config(self, custom_config=None):
        """Get Kafka configuration dictionary"""
        config = {
            'bootstrap.servers': self.KAFKA_BOOTSTRAP_SERVERS,
            'group.id': 'streamlit-consumer',
            'auto.offset.reset': 'earliest',
            'enable.auto.commit': False
        }
        if custom_config:
            config.update(custom_config)
            
        return config
    
    @classmethod
    def get_minio_config(self):
        """Get MinIO configuration dictionary"""
        return {
            'endpoint': self.MINIO_ENDPOINT,
            'access_key': self.MINIO_ACCESS_KEY,
            'secret_key': self.MINIO_SECRET_KEY
        }
import pandas as pd
import json
import os
import logging
from datetime import datetime
from typing import List, Dict, Optional, Tuple, Iterator
from pathlib import Path

logger = logging.getLogger(__name__)

class DataProcessor:
    """Utility class for processing Kafka messages into CSV/Parquet formats"""
    
    def __init__(self, temp_dir: str = './temp'):
        """Initialize with temporary directory for file processing"""
        self.temp_dir = Path(temp_dir)
        self.temp_dir.mkdir(exist_ok=True)

    def generate_filepath(self, topic: str, custom_filename: Optional[str] = None) -> Path:
        # Generate filename if not provided
        if not custom_filename:
            timestamp = datetime.now().strftime('%Y%m%d_%H%M%S')
            custom_filename = f"kafka_{topic}_data_{timestamp}.txt"
            return self.temp_dir / f'{custom_filename}' 
        return self.temp_dir / f'{custom_filename}' 

    def messages_to_dataframe(self, messages: Iterator[Dict]) -> pd.DataFrame:
        """Convert Kafka messages to pandas DataFrame"""
        processed_messages = []
        
        for message in messages:
            try:
                processed_msg = self._flatten_message(message)
                processed_messages.append(processed_msg)
            except Exception as e:
                logger.error(f"Error processing message: {e}")
                continue
        
        if not processed_messages:
            # Return empty DataFrame with basic structure
            return pd.DataFrame(columns=[
                'topic', 'partition', 'offset', 'timestamp', 
                'timestamp_formatted', 'key', 'value'
            ])
        
        df = pd.DataFrame(processed_messages)
        
        # Convert timestamp to datetime
        if 'timestamp' in df.columns:
            df['timestamp_formatted'] = pd.to_datetime(
                df['timestamp'], 
                unit='ms', 
                errors='coerce'
            )
        
        return df
    
    def _flatten_message(self, message: Dict) -> Dict:
        """Flatten a Kafka message for DataFrame conversion"""
        flattened = {
            'topic': message.get('topic'),
            'partition': message.get('partition'),
            'offset': message.get('offset'),
            'timestamp': message.get('timestamp', (None, None))[1] if message.get('timestamp') else None,
            'key': message.get('key'),
            'value': message.get('value')
        }
        
        # If we have parsed JSON value, flatten it
        if 'parsed_value' in message and isinstance(message['parsed_value'], dict):
            # Add parsed fields with 'data_' prefix to avoid conflicts
            for key, value in message['parsed_value'].items():
                if isinstance(value, (dict, list)):
                    # Convert complex objects to JSON strings
                    flattened[f'data_{key}'] = json.dumps(value)
                else:
                    flattened[f'data_{key}'] = value
        
        return flattened
    
    def save_as_csv(self, df: pd.DataFrame, filename: str, topic: str) -> Tuple[bool, str]:
        """Save DataFrame as CSV file"""
        try:
            if df.empty:
                return False, "No data to save"
            
            # Create filename with topic and timestamp
            timestamp = datetime.now().strftime('%Y%m%d_%H%M%S')
            if not filename.endswith('.csv'):
                filename = f"{filename}.csv"
            
            file_path = self.temp_dir / f"{topic}_{timestamp}_{filename}"
            
            # Save CSV
            df.to_csv(file_path, index=False, encoding='utf-8')
            
            return True, str(file_path)
            
        except Exception as e:
            return False, f"Error saving CSV: {str(e)}"
    
    def save_as_parquet(self, df: pd.DataFrame, filename: str, topic: str) -> Tuple[bool, str]:
        """Save DataFrame as Parquet file"""
        try:
            if df.empty:
                return False, "No data to save"
            
            # Create filename with topic and timestamp
            timestamp = datetime.now().strftime('%Y%m%d_%H%M%S')
            if not filename.endswith('.parquet'):
                filename = f"{filename}.parquet"
            
            file_path = self.temp_dir / f"{topic}_{timestamp}_{filename}"
            
            # Convert any remaining objects to strings for Parquet compatibility
            df_copy = df.copy()
            for col in df_copy.columns:
                if df_copy[col].dtype == 'object':
                    df_copy[col] = df_copy[col].astype(str)
            
            # Save Parquet
            df_copy.to_parquet(file_path, index=False, engine='pyarrow')
            
            return True, str(file_path)
            
        except Exception as e:
            return False, f"Error saving Parquet: {str(e)}"
    
    def process_and_save(self, messages: Iterator[Dict], topic: str, 
                        output_format: str = 'parquet', 
                        custom_filename: Optional[str] = None) -> Tuple[bool, str, Optional[str]]:
        """Process messages and save in specified format"""
        try:
            # Convert messages to DataFrame
            df = self.messages_to_dataframe(messages)
            
            if df.empty:
                return False, "No messages to process", None
            
            # Generate filename if not provided
            if not custom_filename:
                timestamp = datetime.now().strftime('%Y%m%d_%H%M%S')
                custom_filename = f"kafka_data_{timestamp}"
            
            # Save based on format
            if output_format.lower() == 'csv':
                success, file_path = self.save_as_csv(df, custom_filename, topic)
            elif output_format.lower() == 'parquet':
                success, file_path = self.save_as_parquet(df, custom_filename, topic)
            else:
                return False, f"Unsupported format: {output_format}", None
            
            if success:
                return True, f"Successfully saved {len(df)} messages", file_path
            else:
                return False, file_path, None  # file_path contains error message
                
        except Exception as e:
            return False, f"Error processing data: {str(e)}", None
    
    def get_dataframe_info(self, df: pd.DataFrame) -> Dict:
        """Get information about the DataFrame"""
        if df.empty:
            return {
                'rows': 0,
                'columns': 0,
                'size_mb': 0,
                'columns_info': []
            }
        
        # Calculate memory usage
        memory_usage = df.memory_usage(deep=True).sum()
        size_mb = memory_usage / (1024 * 1024)
        
        # Get column information
        columns_info = []
        for col in df.columns:
            col_info = {
                'name': col,
                'dtype': str(df[col].dtype),
                'non_null': df[col].count(),
                'null_count': df[col].isnull().sum()
            }
            
            # Add sample values for string columns
            if df[col].dtype == 'object':
                unique_vals = df[col].dropna().unique()
                col_info['sample_values'] = list(unique_vals[:5])
            
            columns_info.append(col_info)
        
        return {
            'rows': len(df),
            'columns': len(df.columns),
            'size_mb': round(size_mb, 2),
            'columns_info': columns_info
        }
    
    def preview_data(self, df: pd.DataFrame, max_rows: int = 100) -> pd.DataFrame:
        """Get a preview of the data"""
        if df.empty:
            return df
        
        return df.head(max_rows)
    
    def clean_temp_files(self, older_than_hours: int = 24):
        """Clean temporary files older than specified hours"""
        try:
            cutoff_time = datetime.now().timestamp() - (older_than_hours * 3600)
            
            for file_path in self.temp_dir.iterdir():
                if file_path.is_file():
                    file_time = file_path.stat().st_mtime
                    if file_time < cutoff_time:
                        file_path.unlink()
                        logger.info(f"Deleted old temp file: {file_path}")
                        
        except Exception as e:
            logger.error(f"Error cleaning temp files: {e}")
    
    def validate_data_quality(self, df: pd.DataFrame) -> Dict:
        """Perform basic data quality checks"""
        if df.empty:
            return {'status': 'empty', 'issues': ['No data available']}
        
        issues = []
        
        # Check for completely null columns
        null_columns = df.columns[df.isnull().all()].tolist()
        if null_columns:
            issues.append(f"Completely null columns: {null_columns}")
        
        # Check for duplicate rows
        duplicate_count = df.duplicated().sum()
        if duplicate_count > 0:
            issues.append(f"Found {duplicate_count} duplicate rows")
        
        # Check for missing required fields
        required_fields = ['topic', 'partition', 'offset']
        missing_fields = [field for field in required_fields if field not in df.columns]
        if missing_fields:
            issues.append(f"Missing required fields: {missing_fields}")
        
        status = 'good' if not issues else 'issues_found'
        
        return {
            'status': status,
            'issues': issues,
            'total_rows': len(df),
            'null_percentage': round((df.isnull().sum().sum() / (len(df) * len(df.columns))) * 100, 2)
        }
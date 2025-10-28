import duckdb
import pandas as pd
import tempfile
import os
import logging
from typing import Tuple, Dict, List, Optional
from pathlib import Path
import re

logger = logging.getLogger(__name__)

class QueryEngine:
    """Query engine for Parquet files using DuckDB"""
    
    def __init__(self):
        """Initialize DuckDB connection"""
        self.conn = duckdb.connect(":memory:")
        self._setup_extensions()
    
    def _setup_extensions(self):
        """Setup DuckDB extensions"""
        try:
            # Install and load parquet extension
            self.conn.execute("INSTALL parquet;")
            self.conn.execute("LOAD parquet;")
        except Exception as e:
            logger.error(f"Error setting up extensions: {e}")
    
    def load_parquet_file(self, file_path: str, table_name: str = "data") -> Tuple[bool, str]:
        """Load a Parquet file into DuckDB"""
        try:
            # Validate file exists and is readable
            if not os.path.exists(file_path):
                return False, f"File not found: {file_path}"
            
            # Clean table name for SQL safety
            table_name = self._sanitize_table_name(table_name)
            
            # Create table from Parquet file
            query = f"CREATE OR REPLACE TABLE {table_name} AS SELECT * FROM read_parquet('{file_path}')"
            self.conn.execute(query)
            
            return True, f"Successfully loaded {file_path} as table '{table_name}'"
            
        except Exception as e:
            return False, f"Error loading Parquet file: {str(e)}"
    
    def load_parquet_data(self, data: bytes, table_name: str = "data") -> Tuple[bool, str]:
        """Load Parquet data from bytes into DuckDB"""
        try:
            # Create temporary file
            with tempfile.NamedTemporaryFile(suffix='.parquet', delete=False) as tmp_file:
                tmp_file.write(data)
                tmp_file_path = tmp_file.name
            
            try:
                # Load the temporary file
                success, message = self.load_parquet_file(tmp_file_path, table_name)
                return success, message
            finally:
                # Clean up temporary file
                try:
                    os.unlink(tmp_file_path)
                except:
                    pass
                    
        except Exception as e:
            return False, f"Error loading Parquet data: {str(e)}"
    
    def execute_query(self, query: str) -> Tuple[bool, pd.DataFrame, str]:
        """Execute a SQL query and return results as DataFrame"""
        try:
            # Validate query
            validation_result = self._validate_query(query)
            if not validation_result[0]:
                return False, pd.DataFrame(), validation_result[1]
            
            # Execute query
            result = self.conn.execute(query).df()
            
            return True, result, f"Query executed successfully. Returned {len(result)} rows."
            
        except Exception as e:
            return False, pd.DataFrame(), f"Query execution error: {str(e)}"
    
    def get_table_info(self, table_name: str = "data") -> Dict:
        """Get information about a loaded table"""
        try:
            table_name = self._sanitize_table_name(table_name)
            
            # Get column information
            columns_query = f"DESCRIBE {table_name}"
            columns_df = self.conn.execute(columns_query).df()
            
            # Get row count
            count_query = f"SELECT COUNT(*) as row_count FROM {table_name}"
            row_count = self.conn.execute(count_query).df().iloc[0]['row_count']
            
            # Get sample data
            sample_query = f"SELECT * FROM {table_name} LIMIT 5"
            sample_df = self.conn.execute(sample_query).df()
            
            return {
                'columns': columns_df.to_dict('records'),
                'row_count': row_count,
                'column_count': len(columns_df),
                'sample_data': sample_df.to_dict('records')
            }
            
        except Exception as e:
            logger.error(f"Error getting table info: {e}")
            return {}
    
    def get_available_tables(self) -> List[str]:
        """Get list of available tables"""
        try:
            tables_query = "SHOW TABLES"
            tables_df = self.conn.execute(tables_query).df()
            return tables_df['name'].tolist() if not tables_df.empty else []
        except Exception as e:
            logger.error(f"Error getting tables: {e}")
            return []
    
    def _sanitize_table_name(self, table_name: str) -> str:
        """Sanitize table name for SQL safety"""
        # Remove any non-alphanumeric characters except underscores
        sanitized = re.sub(r'[^a-zA-Z0-9_]', '_', table_name)
        
        # Ensure it starts with a letter or underscore
        if sanitized and not sanitized[0].isalpha() and sanitized[0] != '_':
            sanitized = f"t_{sanitized}"
        
        # Ensure it's not empty
        if not sanitized:
            sanitized = "data"
            
        return sanitized
    
    def _validate_query(self, query: str) -> Tuple[bool, str]:
        """Basic query validation"""
        if not query or not query.strip():
            return False, "Query cannot be empty"
        
        # Convert to lowercase for checking
        query_lower = query.lower().strip()
        
        # Check for dangerous operations
        dangerous_keywords = [
            'drop table', 'drop database', 'delete from', 'truncate',
            'alter table', 'create table', 'insert into', 'update',
            'grant', 'revoke', 'create user', 'drop user'
        ]
        
        for keyword in dangerous_keywords:
            if keyword in query_lower:
                return False, f"Query contains potentially dangerous operation: {keyword}"
        
        # Ensure query starts with SELECT
        if not query_lower.startswith('select'):
            return False, "Only SELECT queries are allowed"
        
        return True, "Query validation passed"
    
    def get_query_suggestions(self, table_name: str = "data") -> List[str]:
        """Get sample query suggestions for the loaded data"""
        try:
            table_info = self.get_table_info(table_name)
            if not table_info:
                return []
            
            columns = [col['column_name'] for col in table_info['columns']]
            
            suggestions = [
                f"SELECT * FROM {table_name} LIMIT 10",
                f"SELECT COUNT(*) FROM {table_name}",
            ]
            
            # Add column-specific suggestions
            if 'timestamp_formatted' in columns:
                suggestions.extend([
                    f"SELECT * FROM {table_name} ORDER BY timestamp_formatted DESC LIMIT 10",
                    f"SELECT DATE(timestamp_formatted) as date, COUNT(*) as count FROM {table_name} GROUP BY DATE(timestamp_formatted)"
                ])
            
            if 'topic' in columns:
                suggestions.append(f"SELECT topic, COUNT(*) as message_count FROM {table_name} GROUP BY topic")
            
            if 'partition' in columns:
                suggestions.append(f"SELECT partition, COUNT(*) as message_count FROM {table_name} GROUP BY partition")
            
            # Add column listing
            if columns:
                first_few_cols = ', '.join(columns[:5])
                if len(columns) > 5:
                    first_few_cols += f" -- and {len(columns) - 5} more columns"
                suggestions.append(f"SELECT {first_few_cols} FROM {table_name} LIMIT 5")
            
            return suggestions
            
        except Exception as e:
            logger.error(f"Error generating suggestions: {e}")
            return [f"SELECT * FROM {table_name} LIMIT 10"]
    
    def analyze_data(self, table_name: str = "data") -> Dict:
        """Perform basic data analysis"""
        try:
            table_name = self._sanitize_table_name(table_name)
            analysis = {}
            
            # Basic statistics
            basic_stats_query = f"""
            SELECT 
                COUNT(*) as total_rows,
                COUNT(DISTINCT topic) as unique_topics,
                MIN(timestamp_formatted) as earliest_timestamp,
                MAX(timestamp_formatted) as latest_timestamp
            FROM {table_name}
            """
            
            try:
                stats_df = self.conn.execute(basic_stats_query).df()
                analysis['basic_stats'] = stats_df.to_dict('records')[0]
            except:
                pass
            
            # Topic distribution
            try:
                topic_dist_query = f"""
                SELECT topic, COUNT(*) as message_count 
                FROM {table_name} 
                GROUP BY topic 
                ORDER BY message_count DESC
                """
                topic_df = self.conn.execute(topic_dist_query).df()
                analysis['topic_distribution'] = topic_df.to_dict('records')
            except:
                pass
            
            # Partition distribution
            try:
                partition_dist_query = f"""
                SELECT partition, COUNT(*) as message_count 
                FROM {table_name} 
                GROUP BY partition 
                ORDER BY partition
                """
                partition_df = self.conn.execute(partition_dist_query).df()
                analysis['partition_distribution'] = partition_df.to_dict('records')
            except:
                pass
            
            return analysis
            
        except Exception as e:
            logger.error(f"Error analyzing data: {e}")
            return {}
    
    def close(self):
        """Close the database connection"""
        try:
            self.conn.close()
        except:
            pass
    
    def __del__(self):
        """Destructor to ensure connection is closed"""
        self.close()
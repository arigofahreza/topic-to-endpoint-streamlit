from confluent_kafka import Consumer, KafkaException, KafkaError
from confluent_kafka.admin import AdminClient, ConfigResource
import json
import logging
from datetime import datetime, timedelta
from typing import List, Dict, Optional, Generator, Tuple
import streamlit as st
from pathlib import Path

logger = logging.getLogger(__name__)

class KafkaUtils:
    """Utility class for Kafka operations"""
    
    def __init__(self, config: Dict):
        """Initialize with Kafka configuration"""
        self.config = config
        self.admin_client = AdminClient({
            'bootstrap.servers': config['bootstrap.servers']
        })
    
    def test_connection(self) -> Tuple[bool, str]:
        """Test Kafka connection"""
        try:
            # Try to get cluster metadata
            metadata = self.admin_client.list_topics(timeout=10)
            if metadata.topics:
                return True, f"Connection successful! Found {len(metadata.topics)} topics."
            else:
                return True, "Connection successful! No topics found."
        except KafkaException as e:
            return False, f"Connection failed: {str(e)}"
        except Exception as e:
            return False, f"Unexpected error: {str(e)}"
    
    def get_topics(self) -> List[str]:
        """Get list of available topics"""
        try:
            metadata = self.admin_client.list_topics(timeout=10)
            return list(metadata.topics.keys())
        except Exception as e:
            logger.error(f"Error getting topics: {e}")
            return []
    
    def get_topic_info(self, topic: str) -> Optional[Dict]:
        """Get information about a specific topic"""
        try:
            metadata = self.admin_client.list_topics(topic, timeout=10)
            if topic in metadata.topics:
                topic_metadata = metadata.topics[topic]
                return {
                    'name': topic,
                    'partitions': len(topic_metadata.partitions),
                    'partition_info': [
                        {
                            'id': p.id,
                            'leader': p.leader,
                            'replicas': p.replicas,
                            'isrs': p.isrs
                        } for p in topic_metadata.partitions.values()
                    ]
                }
            return None
        except Exception as e:
            logger.error(f"Error getting topic info for {topic}: {e}")
            return None
    
    def create_consumer(self, additional_config: Optional[Dict] = None) -> Consumer:
        """Create a Kafka consumer"""
        consumer_config = self.config.copy()
        if additional_config:
            consumer_config.update(additional_config)
        
        return Consumer(consumer_config)
    
    @staticmethod
    def append_to_file(file_path: Path, data: dict) -> bool:
        """Append data to a file"""
        fieldnames = list(data.keys())
        values = [str(data.get(k, '')) for k in fieldnames]
        write_header = not file_path.exists() or file_path.stat().st_size == 0
        try:
            with open(file_path, 'a', encoding='utf-8') as f:
                if write_header:
                    f.write(','.join(fieldnames) + '\n')
                f.write(','.join(values) + '\n')
            return True
        except Exception as e:
            logger.error(f"Error appending to file {file_path}: {e}")
            return False
    
    def consume_messages_by_count(self, file_path: Path, topic: str, message_count: int) -> None:
        """Consume a specific number of messages from a topic"""
        consumer = self.create_consumer()

        try:
            consumer.subscribe([topic])
            consumed_count = 0
            
            while consumed_count < message_count:
                msg = consumer.poll(timeout=0.1)
                
                if msg is None:
                    continue
                
                if msg.error():
                    if msg.error().code() == KafkaError._PARTITION_EOF:
                        # End of partition, break if we haven't found any messages
                        if consumed_count == 0:
                            break
                        continue
                    else:
                        logger.error(f"Consumer error: {msg.error()}")
                        break
                
                try:
                    # Parse message
                    message_data = {
                        'topic': msg.topic(),
                        'partition': msg.partition(),
                        'offset': msg.offset(),
                        'timestamp': msg.timestamp(),
                        'key': msg.key().decode('utf-8') if msg.key() else None,
                        'value': msg.value().decode('utf-8') if msg.value() else None
                    }
                    
                    status = self.append_to_file(file_path, message_data)
                    if not status:
                        logger.error(f"Failed to append message to file {file_path}")
                        break
                    consumed_count += 1
                    
                except Exception as e:
                    logger.error(f"Error processing message: {e}")
                    continue
        
        finally:
            consumer.close()

    def consume_messages_by_date_range(self, file_path: Path, topic: str, start_date: datetime,
                                         end_date: datetime) -> None:
        """Consume messages within a date range"""
        consumer = self.create_consumer()
        
        try:
            consumer.subscribe([topic])
            
            # Convert dates to timestamps (milliseconds)
            start_timestamp = int(start_date.timestamp() * 1000)
            end_timestamp = int(end_date.timestamp() * 1000)
            
            while True:
                msg = consumer.poll(timeout=5.0)
                
                if msg is None:
                    continue
                
                if msg.error():
                    if msg.error().code() == KafkaError._PARTITION_EOF:
                        break
                    else:
                        logger.error(f"Consumer error: {msg.error()}")
                        break
                
                try:
                    # Check timestamp
                    msg_timestamp = msg.timestamp()[1] if msg.timestamp()[1] else 0
                    
                    if msg_timestamp < start_timestamp:
                        continue
                    elif msg_timestamp > end_timestamp:
                        break
                    
                    # Parse message
                    message_data = {
                        'topic': msg.topic(),
                        'partition': msg.partition(),
                        'offset': msg.offset(),
                        'timestamp': msg.timestamp(),
                        'key': msg.key().decode('utf-8') if msg.key() else None,
                        'value': msg.value().decode('utf-8') if msg.value() else None
                    }
                    
                    status = self.append_to_file(file_path, message_data)
                    if not status:
                        logger.error(f"Failed to append message to file {file_path}")
                        break
                    
                except Exception as e:
                    logger.error(f"Error processing message: {e}")
                    continue
        
        finally:
            consumer.close()
    
    @staticmethod
    def format_timestamp(timestamp_tuple):
        """Format Kafka timestamp tuple to readable string"""
        if timestamp_tuple and timestamp_tuple[1]:
            dt = datetime.fromtimestamp(timestamp_tuple[1] / 1000.0)
            return dt.strftime('%Y-%m-%d %H:%M:%S')
        return 'Unknown'
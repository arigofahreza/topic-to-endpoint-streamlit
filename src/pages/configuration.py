import streamlit as st
import sys
import os
import requests
from datetime import datetime, timedelta
from pathlib import Path

# Add src to path
sys.path.append(str(Path(__file__).parent.parent))

from config.config import Config
from utils.kafka_utils import KafkaUtils
from utils.minio_utils import MinIOUtils
from utils.data_processor import DataProcessor

def show_configuration_page():
    """Configuration page for Kafka and MinIO setup"""
    
    st.title("📋 Configuration")
    st.markdown("Configure Kafka connection and data processing settings")
    
    # Initialize session state
    if 'kafka_config' not in st.session_state:
        st.session_state.kafka_config = {}
    if 'kafka_connected' not in st.session_state:
        st.session_state.kafka_connected = False
    if 'minio_connected' not in st.session_state:
        st.session_state.minio_connected = False
    if 'available_topics' not in st.session_state:
        st.session_state.available_topics = []
    
    # Kafka Configuration Section
    st.header("🔗 Kafka Configuration")
    
    col1, col2 = st.columns(2)
    
    with col1:
        bootstrap_servers = st.text_input(
            "Bootstrap Servers",
            value=Config.KAFKA_BOOTSTRAP_SERVERS,
            help="Kafka broker addresses (e.g., localhost:9092)"
        )
    
    # Test Kafka Connection
    if st.button("🔍 Test Kafka Connection", type="primary"):
        with st.spinner("Testing Kafka connection..."):
            kafka_config = {
                'bootstrap.servers': bootstrap_servers,
                'group.id': 'streamlit-consumer-test',
                'auto.offset.reset': 'earliest'
            }
            
            kafka_utils = KafkaUtils(kafka_config)
            success, message = kafka_utils.test_connection()
            
            if success:
                st.success(message)
                st.session_state.kafka_connected = True
                st.session_state.kafka_config = kafka_config
                
                # Get available topics
                topics = kafka_utils.get_topics()
                st.session_state.available_topics = topics
            else:
                st.error(message)
                st.session_state.kafka_connected = False
    
    # MinIO Configuration Section
    st.header("💾 MinIO Configuration")
    
    col1, col2 = st.columns(2)
    
    with col1:
        minio_endpoint = st.text_input(
            "MinIO Endpoint",
            value=Config.MINIO_ENDPOINT,
            help="MinIO server endpoint (e.g., localhost:9000)"
        )
        
        minio_access_key = st.text_input(
            "Access Key",
            value=Config.MINIO_ACCESS_KEY
        )
    
    with col2:
        minio_secret_key = st.text_input(
            "Secret Key",
            value=Config.MINIO_SECRET_KEY,
            type="password"
        )
        
        minio_bucket = st.text_input(
            "Bucket Name",
            value=Config.MINIO_BUCKET_NAME,
            help="Bucket where files will be stored"
        )
    
    # Test MinIO Connection
    if st.button("🔍 Test MinIO Connection", type="primary"):
        with st.spinner("Testing MinIO connection..."):
            minio_config = {
                'endpoint': minio_endpoint,
                'access_key': minio_access_key,
                'secret_key': minio_secret_key,
                'bucket_name': minio_bucket
            }
            
            minio_utils = MinIOUtils(minio_config)
            success, message = minio_utils.test_connection()
            
            if success:
                st.success(message)
                st.session_state.minio_connected = True
                st.session_state.minio_config = minio_config
                
                # Ensure bucket exists
                bucket_created = minio_utils.ensure_bucket_exists()
                if bucket_created:
                    st.info(f"✅ Bucket '{minio_bucket}' is ready")
            else:
                st.error(message)
                st.session_state.minio_connected = False
    
    # Topic Selection and Consumption Configuration
    if st.session_state.kafka_connected:
        st.header("📊 Topic Selection & Consumption")
        
        # Refresh Topics Button
        col1, col2 = st.columns([1, 3])
        with col1:
            if st.button("🔄 Refresh Topics", help="Refresh the list of available topics"):
                with st.spinner("Refreshing topics..."):
                    kafka_utils = KafkaUtils(st.session_state.kafka_config)
                    topics = kafka_utils.get_topics()
                    st.session_state.available_topics = topics
                    if topics:
                        st.success(f"✅ Found {len(topics)} topics")
                    else:
                        st.warning("⚠️ No topics found")
        
        if st.session_state.available_topics:
            selected_topic = st.selectbox(
                "Select Topic",
                options=st.session_state.available_topics,
                help="Choose a Kafka topic to consume from"
            )
            
            # Show topic information
            if selected_topic:
                with st.expander(f"ℹ️ Topic Information: {selected_topic}"):
                    kafka_utils = KafkaUtils(st.session_state.kafka_config)
                    topic_info = kafka_utils.get_topic_info(selected_topic)
                    
                    if topic_info:
                        st.json(topic_info)
                    else:
                        st.warning("Could not retrieve topic information")
            
            # Consumption method
            st.subheader("Consumption Method")
            consumption_method = st.radio(
                "Choose consumption method:",
                options=["By Message Count", "By Date Range", "All Messages"],
                horizontal=True
            )
            
            consumption_config = {}
            
            if consumption_method == "By Message Count":
                message_count = st.number_input(
                    "Number of Messages",
                    min_value=1,
                    max_value=100000,
                    value=1000,
                    help="Maximum number of messages to consume"
                )
                consumption_config = {
                    'method': 'count',
                    'count': message_count
                }
            
            elif consumption_method == "By Date Range":
                col1, col2 = st.columns(2)
                
                with col1:
                    start_date = st.date_input(
                        "Start Date",
                        value=datetime.now().date() - timedelta(days=1)
                    )
                    start_time = st.time_input(
                        "Start Time",
                        value=datetime.now().time()
                    )
                
                with col2:
                    end_date = st.date_input(
                        "End Date",
                        value=datetime.now().date()
                    )
                    end_time = st.time_input(
                        "End Time",
                        value=datetime.now().time()
                    )
                
                start_datetime = datetime.combine(start_date, start_time)
                end_datetime = datetime.combine(end_date, end_time)
                
                consumption_config = {
                    'method': 'date_range',
                    'start_date': start_datetime,
                    'end_date': end_datetime
                }
            
            else:  # All Messages
                max_messages = st.number_input(
                    "Safety Limit (Max Messages)",
                    min_value=1000,
                    max_value=1000000,
                    value=50000,
                    help="Safety limit to prevent consuming too many messages"
                )
                consumption_config = {
                    'method': 'all',
                    'max_messages': max_messages
                }
            
            # Output Configuration
            st.subheader("Output Configuration")
            
            # Output Method Selection
            output_method = st.radio(
                "Choose Output Method:",
                options=["📁 Save to File", "🌐 Send to API"],
                horizontal=True,
                help="Select whether to save data as file or send to external API"
            )
            
            if output_method == "📁 Save to File":
                # File Configuration
                st.markdown("**File Configuration**")
                
                col1, col2 = st.columns(2)
                
                with col1:
                    # Only CSV format for file output
                    st.selectbox(
                        "Output Format",
                        options=["csv"],
                        index=0,
                        disabled=True,
                        help="CSV format is used for file output. Parquet will be generated for querying if needed."
                    )
                
                with col2:
                    custom_filename = st.text_input(
                        "Custom Filename (Optional)",
                        placeholder="kafka_data_2024",
                        help="Leave empty for auto-generated filename"
                    )
                
                # MinIO requirement for file output
                if not st.session_state.get('minio_connected', False):
                    st.warning("⚠️ MinIO connection required for file output. Please configure MinIO above.")
                
                output_config = {
                    'method': 'file',
                    'format': 'csv',
                    'filename': custom_filename,
                    'minio_required': True
                }
            
            else:  # API Output
                # API Configuration
                st.markdown("**API Configuration**")
                
                col1, col2 = st.columns(2)
                
                with col1:
                    api_host = st.text_input(
                        "Hostname/IP Address",
                        placeholder="api.example.com or 192.168.1.100",
                        help="Enter hostname or IP address of the API server"
                    )
                    
                    api_port = st.number_input(
                        "Port",
                        min_value=1,
                        max_value=65535,
                        value=8080,
                        help="API server port number"
                    )
                
                with col2:
                    api_method = st.selectbox(
                        "HTTP Method",
                        options=["POST", "PUT", "PATCH"],
                        index=0,
                        help="HTTP method to use for API calls"
                    )
                    
                    api_endpoint = st.text_input(
                        "Endpoint Path",
                        placeholder="/api/kafka-data",
                        help="API endpoint path (e.g., /api/data, /webhook)"
                    )
                
                # API Headers Configuration
                st.markdown("**Headers (Optional)**")
                
                # Content-Type header
                content_type = st.selectbox(
                    "Content-Type",
                    options=["application/json", "application/x-www-form-urlencoded", "text/plain"],
                    index=0
                )
                
                # Additional headers
                with st.expander("➕ Additional Headers"):
                    num_headers = st.number_input("Number of additional headers", min_value=0, max_value=10, value=0)
                    
                    additional_headers = {}
                    for i in range(num_headers):
                        col_key, col_value = st.columns(2)
                        with col_key:
                            header_key = st.text_input(f"Header Key {i+1}", key=f"header_key_{i}")
                        with col_value:
                            header_value = st.text_input(f"Header Value {i+1}", key=f"header_value_{i}")
                        
                        if header_key and header_value:
                            additional_headers[header_key] = header_value
                
                # Authentication
                with st.expander("🔐 Authentication (Optional)"):
                    auth_type = st.selectbox(
                        "Authentication Type",
                        options=["None", "Bearer Token", "Basic Auth", "API Key"],
                        index=0
                    )
                    
                    auth_config = {}
                    if auth_type == "Bearer Token":
                        token = st.text_input("Bearer Token", type="password")
                        if token:
                            auth_config = {"type": "bearer", "token": token}
                    
                    elif auth_type == "Basic Auth":
                        username = st.text_input("Username")
                        password = st.text_input("Password", type="password")
                        if username and password:
                            auth_config = {"type": "basic", "username": username, "password": password}
                    
                    elif auth_type == "API Key":
                        api_key_header = st.text_input("API Key Header Name", value="X-API-Key")
                        api_key_value = st.text_input("API Key Value", type="password")
                        if api_key_header and api_key_value:
                            auth_config = {"type": "api_key", "header": api_key_header, "value": api_key_value}
                
                # Test API Connection
                if api_host and api_port and api_endpoint:
                    if st.button("🔍 Test API Connection"):
                        test_api_connection(api_host, api_port, api_endpoint, api_method, content_type, additional_headers, auth_config)
                
                output_config = {
                    'method': 'api',
                    'host': api_host,
                    'port': api_port,
                    'endpoint': api_endpoint,
                    'http_method': api_method,
                    'content_type': content_type,
                    'headers': additional_headers,
                    'auth': auth_config,
                    'minio_required': False
                }
            
            # Process and Save
            processing_disabled = False
            if output_config['method'] == 'file' and not st.session_state.get('minio_connected', False):
                processing_disabled = True
            
            if st.button("🚀 Start Processing", type="primary", disabled=processing_disabled):
                if output_config['method'] == 'file' and not st.session_state.get('minio_connected', False):
                    st.error("Please configure and test MinIO connection first!")
                    return
                
                if output_config['method'] == 'api' and not (output_config['host'] and output_config['port'] and output_config['endpoint']):
                    st.error("Please complete API configuration (host, port, endpoint) first!")
                    return
                
                process_kafka_data(
                    selected_topic, 
                    consumption_config, 
                    output_config,
                    st.session_state.kafka_config,
                    st.session_state.get('minio_config', {})
                )
        
        else:
            st.warning("No topics found. Please check your Kafka connection.")
    
    else:
        st.info("Please configure and test Kafka connection to see available topics.")

def test_api_connection(host, port, endpoint, method, content_type, headers, auth_config):
    """Test API connection"""
    import requests
    import json
    
    try:
        # Build URL
        protocol = "https" if port == 443 else "http"
        url = f"{protocol}://{host}:{port}{endpoint}"
        
        # Prepare headers
        api_headers = {"Content-Type": content_type}
        api_headers.update(headers)
        
        # Add authentication headers
        if auth_config:
            if auth_config.get('type') == 'bearer':
                api_headers['Authorization'] = f"Bearer {auth_config['token']}"
            elif auth_config.get('type') == 'api_key':
                api_headers[auth_config['header']] = auth_config['value']
        
        # Prepare test data
        test_data = {
            "test": True,
            "message": "API connection test from Kafka Topic to File Streamlit App",
            "timestamp": datetime.now().isoformat()
        }
        
        # Send request based on content type
        if content_type == "application/json":
            response = requests.request(
                method=method.upper(),
                url=url,
                json=test_data,
                headers=api_headers,
                timeout=10,
                auth=requests.auth.HTTPBasicAuth(auth_config.get('username', ''), auth_config.get('password', '')) 
                     if auth_config.get('type') == 'basic' else None
            )
        else:
            response = requests.request(
                method=method.upper(),
                url=url,
                data=json.dumps(test_data) if content_type == "application/json" else str(test_data),
                headers=api_headers,
                timeout=10,
                auth=requests.auth.HTTPBasicAuth(auth_config.get('username', ''), auth_config.get('password', '')) 
                     if auth_config.get('type') == 'basic' else None
            )
        
        if 200 <= response.status_code < 300:
            st.success(f"✅ API connection successful! Status: {response.status_code}")
            with st.expander("📋 Response Details"):
                st.json({
                    "status_code": response.status_code,
                    "headers": dict(response.headers),
                    "response_text": response.text[:500] + "..." if len(response.text) > 500 else response.text
                })
        else:
            st.error(f"❌ API connection failed! Status: {response.status_code}")
            st.error(f"Response: {response.text[:200]}...")
            
    except requests.exceptions.ConnectionError:
        st.error("❌ Connection Error: Could not connect to the API server. Please check host and port.")
    except requests.exceptions.Timeout:
        st.error("❌ Timeout Error: API server did not respond within 10 seconds.")
    except Exception as e:
        st.error(f"❌ Error testing API connection: {str(e)}")

def process_kafka_data(topic, consumption_config, output_config, kafka_config, minio_config):
    """Process Kafka data and save to file or send to API"""
    
    # Initialize utilities
    kafka_utils = KafkaUtils(kafka_config)
    data_processor = DataProcessor()
    
    # Progress tracking
    progress_bar = st.progress(0)
    status_text = st.empty()
    
    try:
        status_text.text("Starting data consumption...")
        progress_bar.progress(10)
        
        # Consume messages based on method
        messages = None
        if consumption_config['method'] == 'count':
            messages = kafka_utils.consume_messages_by_count(topic, consumption_config['count'])
        elif consumption_config['method'] == 'date_range':
            messages = kafka_utils.consume_messages_by_date_range(
                topic, 
                consumption_config['start_date'], 
                consumption_config['end_date']
            )
        elif consumption_config['method'] == 'all':
            messages = kafka_utils.consume_all_messages(topic, consumption_config['max_messages'])
        
        progress_bar.progress(30)
        status_text.text("Processing messages...")
        
        if output_config['method'] == 'file':
            # File output - save as CSV and optionally to MinIO
            custom_filename = output_config.get('filename', '')
            success, message, file_path = data_processor.process_and_save(
                messages, topic, 'csv', custom_filename
            )
            
            progress_bar.progress(60)
            
            if success and file_path:
                # Upload to MinIO
                minio_utils = MinIOUtils(minio_config)
                status_text.text("Uploading to MinIO...")
                
                upload_success, upload_message = minio_utils.upload_file(file_path)
                
                progress_bar.progress(90)
                
                if upload_success:
                    # Clean up local file
                    try:
                        os.remove(file_path)
                    except:
                        pass
                    
                    progress_bar.progress(100)
                    status_text.text("✅ Processing completed!")
                    
                    st.success(f"✅ {message}")
                    st.success(f"📁 {upload_message}")
                    st.info("💡 CSV file saved to MinIO. You can convert it to Parquet in the Query page for analytics.")
                    
                    # Show data preview
                    show_data_preview(data_processor, kafka_utils, topic, consumption_config)
                else:
                    st.error(f"❌ Upload failed: {upload_message}")
            else:
                st.error(f"❌ Processing failed: {message}")
                
        else:  # API output
            # Convert messages to DataFrame for processing
            df = data_processor.messages_to_dataframe(messages)
            
            progress_bar.progress(60)
            
            if not df.empty:
                status_text.text("Sending data to API...")
                
                # Send to API
                api_success, api_message = send_data_to_api(df, output_config)
                
                progress_bar.progress(100)
                status_text.text("✅ Processing completed!")
                
                if api_success:
                    st.success(f"✅ Successfully sent {len(df)} messages to API")
                    st.success(f"🌐 {api_message}")
                    
                    # Show data preview
                    show_data_preview_from_df(df)
                else:
                    st.error(f"❌ API send failed: {api_message}")
            else:
                st.error("❌ No messages to send to API")
    
    except Exception as e:
        st.error(f"❌ Error during processing: {str(e)}")
    
    finally:
        progress_bar.empty()
        status_text.empty()

def send_data_to_api(df, output_config):
    """Send DataFrame data to API"""
    import requests
    import json
    
    try:
        # Build URL
        protocol = "https" if output_config['port'] == 443 else "http"
        url = f"{protocol}://{output_config['host']}:{output_config['port']}{output_config['endpoint']}"
        
        # Prepare headers
        headers = {"Content-Type": output_config['content_type']}
        headers.update(output_config.get('headers', {}))
        
        # Add authentication headers
        auth_config = output_config.get('auth', {})
        auth = None
        
        if auth_config:
            if auth_config.get('type') == 'bearer':
                headers['Authorization'] = f"Bearer {auth_config['token']}"
            elif auth_config.get('type') == 'api_key':
                headers[auth_config['header']] = auth_config['value']
            elif auth_config.get('type') == 'basic':
                auth = requests.auth.HTTPBasicAuth(auth_config.get('username', ''), auth_config.get('password', ''))
        
        # Convert DataFrame to JSON
        data_to_send = {
            "topic": df.iloc[0]['topic'] if 'topic' in df.columns else 'unknown',
            "timestamp": datetime.now().isoformat(),
            "message_count": len(df),
            "messages": df.to_dict('records')
        }
        
        # Send request
        if output_config['content_type'] == "application/json":
            response = requests.request(
                method=output_config['http_method'].upper(),
                url=url,
                json=data_to_send,
                headers=headers,
                auth=auth,
                timeout=30
            )
        else:
            response = requests.request(
                method=output_config['http_method'].upper(),
                url=url,
                data=json.dumps(data_to_send),
                headers=headers,
                auth=auth,
                timeout=30
            )
        
        if 200 <= response.status_code < 300:
            return True, f"API call successful (Status: {response.status_code})"
        else:
            return False, f"API call failed (Status: {response.status_code}): {response.text[:200]}"
            
    except Exception as e:
        return False, f"Error sending to API: {str(e)}"

def show_data_preview(data_processor, kafka_utils, topic, consumption_config):
    """Show data preview for file output"""
    with st.expander("📊 Data Preview"):
        # Re-read some messages for preview
        preview_messages = kafka_utils.consume_messages_by_count(topic, min(100, consumption_config.get('count', 100)))
        df = data_processor.messages_to_dataframe(preview_messages)
        
        if not df.empty:
            st.dataframe(df.head(10))
            
            # Show data info
            data_info = data_processor.get_dataframe_info(df)
            st.json(data_info)

def show_data_preview_from_df(df):
    """Show data preview from existing DataFrame"""
    with st.expander("📊 Data Preview"):
        st.dataframe(df.head(10))
        
        # Show basic stats
        st.markdown(f"**Total Messages:** {len(df)}")
        st.markdown(f"**Columns:** {len(df.columns)}")
        if 'topic' in df.columns:
            st.markdown(f"**Topics:** {df['topic'].nunique()}")
        if 'partition' in df.columns:
            st.markdown(f"**Partitions:** {df['partition'].nunique()}")

if __name__ == "__main__":
    show_configuration_page()
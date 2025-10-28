import streamlit as st
import sys
import os
import tempfile
from pathlib import Path
import pandas as pd

# Add src to path
sys.path.append(str(Path(__file__).parent.parent))

from config.config import Config
from utils.minio_utils import MinIOUtils
from utils.query_engine import QueryEngine

def show_query_page():
    """Query page for exploring Parquet files"""
    
    st.title("🔍 Query & Explore Data")
    st.markdown("Explore and query your processed Kafka data stored in MinIO")
    
    # Initialize session state
    if 'minio_config' not in st.session_state:
        st.session_state.minio_config = Config.get_minio_config()
    if 'current_file' not in st.session_state:
        st.session_state.current_file = None
    if 'query_engine' not in st.session_state:
        st.session_state.query_engine = QueryEngine()
    if 'query_history' not in st.session_state:
        st.session_state.query_history = []
    
    # MinIO Configuration (if not already configured)
    with st.sidebar:
        st.header("⚙️ MinIO Configuration")
        
        minio_endpoint = st.text_input(
            "MinIO Endpoint",
            value=st.session_state.minio_config.get('endpoint', 'localhost:9000'),
            key="query_minio_endpoint"
        )
        
        minio_access_key = st.text_input(
            "Access Key",
            value=st.session_state.minio_config.get('access_key', 'minioadmin'),
            key="query_minio_access_key"
        )
        
        minio_secret_key = st.text_input(
            "Secret Key",
            value=st.session_state.minio_config.get('secret_key', 'minioadmin'),
            type="password",
            key="query_minio_secret_key"
        )
        
        minio_bucket = st.text_input(
            "Bucket Name",
            value=st.session_state.minio_config.get('bucket_name', 'kafka-data'),
            key="query_minio_bucket"
        )
        
        minio_secure = st.checkbox(
            "Use HTTPS",
            value=st.session_state.minio_config.get('secure', False),
            key="query_minio_secure"
        )
        
        if st.button("Update MinIO Config"):
            st.session_state.minio_config = {
                'endpoint': minio_endpoint,
                'access_key': minio_access_key,
                'secret_key': minio_secret_key,
                'secure': minio_secure,
                'bucket_name': minio_bucket
            }
            st.success("Configuration updated!")
    
    # File Selection Section
    st.header("📁 File Selection")
    
    col1, col2 = st.columns([3, 1])
    
    with col1:
        if st.button("🔄 Refresh File List", type="secondary"):
            st.session_state.file_list = None  # Force refresh
    
    with col2:
        auto_refresh = st.checkbox("Auto-refresh", value=True)
    
    # Get file list
    if 'file_list' not in st.session_state or st.session_state.file_list is None or auto_refresh:
        with st.spinner("Loading files from MinIO..."):
            minio_utils = MinIOUtils(st.session_state.minio_config)
            
            # Test connection first
            connection_success, connection_message = minio_utils.test_connection()
            
            if connection_success:
                # Get Parquet files
                parquet_files = minio_utils.list_files(file_extension='.parquet')
                csv_files = minio_utils.list_files(file_extension='.csv')
                
                all_files = parquet_files + csv_files
                st.session_state.file_list = all_files
            else:
                st.error(f"MinIO connection failed: {connection_message}")
                st.session_state.file_list = []
    
    # Display file list
    if st.session_state.file_list:
        st.subheader(f"Available Files ({len(st.session_state.file_list)})")
        
        # File selection
        file_options = [f"{file['name']} ({MinIOUtils.format_file_size(file['size'])})" 
                       for file in st.session_state.file_list]
        
        selected_file_index = st.selectbox(
            "Select a file to query:",
            range(len(file_options)),
            format_func=lambda x: file_options[x],
            key="file_selector"
        )
        
        selected_file = st.session_state.file_list[selected_file_index]
        
        # Show file information
        with st.expander("ℹ️ File Information"):
            col1, col2, col3 = st.columns(3)
            
            with col1:
                st.metric("File Name", selected_file['name'])
                st.metric("Size", MinIOUtils.format_file_size(selected_file['size']))
            
            with col2:
                st.metric("Last Modified", selected_file['last_modified'].strftime('%Y-%m-%d %H:%M:%S'))
                st.metric("Type", "Parquet" if selected_file['name'].endswith('.parquet') else "CSV")
            
            with col3:
                # File actions
                if st.button("📥 Download File"):
                    download_file(selected_file['name'])
                
                if selected_file['name'].endswith('.csv'):
                    if st.button("� Convert to Parquet", help="Convert CSV to Parquet for better query performance"):
                        convert_csv_to_parquet(selected_file['name'])
                
                if st.button("�🗑️ Delete File", type="secondary"):
                    delete_file(selected_file['name'])
        
        # Load file for querying
        load_button_disabled = False
        load_button_help = "Load file for SQL querying"
        
        if selected_file['name'].endswith('.csv'):
            load_button_help = "Only Parquet files can be loaded for querying. Please convert CSV to Parquet first."
            load_button_disabled = True
        
        if st.button("📊 Load File for Querying", type="primary", disabled=load_button_disabled, help=load_button_help):
            load_file_for_querying(selected_file['name'])
    
    else:
        st.info("No files found in MinIO. Please process some Kafka data first using the Configuration page.")
    
    # Query Section
    if st.session_state.current_file:
        st.header("💻 SQL Query Interface")
        
        # Current loaded file info
        st.info(f"📊 Currently loaded: **{st.session_state.current_file}**")
        
        # Get table info
        table_info = st.session_state.query_engine.get_table_info()
        
        if table_info:
            # Show table overview
            with st.expander("📋 Table Overview"):
                col1, col2, col3 = st.columns(3)
                
                with col1:
                    st.metric("Total Rows", f"{table_info['row_count']:,}")
                
                with col2:
                    st.metric("Columns", table_info['column_count'])
                
                with col3:
                    if st.button("📊 Analyze Data"):
                        show_data_analysis()
                
                # Column information
                st.subheader("Column Information")
                columns_df = pd.DataFrame(table_info['columns'])
                st.dataframe(columns_df, use_container_width=True)
                
                # Sample data
                if table_info['sample_data']:
                    st.subheader("Sample Data")
                    sample_df = pd.DataFrame(table_info['sample_data'])
                    st.dataframe(sample_df, use_container_width=True)
        
        # Query suggestions
        suggestions = st.session_state.query_engine.get_query_suggestions()
        
        col1, col2 = st.columns([3, 1])
        
        with col1:
            st.subheader("🔍 Query Input")
            
            # Pre-defined queries
            if suggestions:
                selected_suggestion = st.selectbox(
                    "Quick Queries:",
                    options=["-- Select a suggestion --"] + suggestions,
                    key="query_suggestions"
                )
                
                if selected_suggestion != "-- Select a suggestion --":
                    st.session_state.current_query = selected_suggestion
        
        with col2:
            st.subheader("📚 Query History")
            if st.session_state.query_history:
                for i, query in enumerate(reversed(st.session_state.query_history[-5:])):
                    if st.button(f"Query {len(st.session_state.query_history) - i}", key=f"history_{i}"):
                        st.session_state.current_query = query
        
        # Query input
        query_text = st.text_area(
            "SQL Query:",
            value=st.session_state.get('current_query', 'SELECT * FROM data LIMIT 10'),
            height=150,
            help="Enter your SQL query here. Only SELECT statements are allowed.",
            key="query_input"
        )
        
        col1, col2, col3 = st.columns([1, 1, 2])
        
        with col1:
            execute_query = st.button("🚀 Execute Query", type="primary")
        
        with col2:
            clear_query = st.button("🧹 Clear", type="secondary")
            if clear_query:
                st.session_state.current_query = ""
                st.rerun()
        
        with col3:
            export_format = st.selectbox("Export Results As:", ["CSV", "JSON", "Excel"], key="export_format")
        
        # Execute query
        if execute_query and query_text.strip():
            execute_sql_query(query_text.strip(), export_format.lower())
    
    else:
        st.info("👆 Please select and load a file above to start querying.")

def load_file_for_querying(filename):
    """Load a file from MinIO for querying"""
    try:
        with st.spinner(f"Loading {filename} for querying..."):
            minio_utils = MinIOUtils(st.session_state.minio_config)
            
            # Download file data
            success, data, message = minio_utils.download_data(filename)
            
            if success:
                # Load into query engine
                if filename.endswith('.parquet'):
                    load_success, load_message = st.session_state.query_engine.load_parquet_data(data)
                else:
                    st.error("Currently only Parquet files are supported for querying.")
                    return
                
                if load_success:
                    st.session_state.current_file = filename
                    st.success(f"✅ {load_message}")
                    st.rerun()
                else:
                    st.error(f"❌ Failed to load file: {load_message}")
            else:
                st.error(f"❌ Failed to download file: {message}")
    
    except Exception as e:
        st.error(f"❌ Error loading file: {str(e)}")

def execute_sql_query(query, export_format):
    """Execute SQL query and display results"""
    try:
        with st.spinner("Executing query..."):
            success, result_df, message = st.session_state.query_engine.execute_query(query)
        
        if success:
            st.success(f"✅ {message}")
            
            # Add to query history
            if query not in st.session_state.query_history:
                st.session_state.query_history.append(query)
            
            # Display results
            if not result_df.empty:
                st.subheader("📊 Query Results")
                
                # Show metrics
                col1, col2, col3 = st.columns(3)
                with col1:
                    st.metric("Rows Returned", len(result_df))
                with col2:
                    st.metric("Columns", len(result_df.columns))
                with col3:
                    # Export button
                    if st.button(f"📥 Export as {export_format.upper()}"):
                        export_results(result_df, export_format)
                
                # Display data
                st.dataframe(result_df, use_container_width=True)
                
                # Additional insights for large results
                if len(result_df) > 1000:
                    st.info(f"💡 Large result set ({len(result_df):,} rows). Consider adding LIMIT to your query for better performance.")
            
            else:
                st.warning("Query executed successfully but returned no results.")
        
        else:
            st.error(f"❌ Query failed: {message}")
    
    except Exception as e:
        st.error(f"❌ Error executing query: {str(e)}")

def export_results(df, format_type):
    """Export query results in specified format"""
    try:
        if format_type == "csv":
            csv_data = df.to_csv(index=False)
            st.download_button(
                label="Download CSV",
                data=csv_data,
                file_name=f"query_results_{pd.Timestamp.now().strftime('%Y%m%d_%H%M%S')}.csv",
                mime="text/csv"
            )
        
        elif format_type == "json":
            json_data = df.to_json(orient='records', indent=2)
            st.download_button(
                label="Download JSON",
                data=json_data,
                file_name=f"query_results_{pd.Timestamp.now().strftime('%Y%m%d_%H%M%S')}.json",
                mime="application/json"
            )
        
        elif format_type == "excel":
            # Create Excel file in memory
            import io
            output = io.BytesIO()
            with pd.ExcelWriter(output, engine='openpyxl') as writer:
                df.to_excel(writer, index=False, sheet_name='Query Results')
            
            st.download_button(
                label="Download Excel",
                data=output.getvalue(),
                file_name=f"query_results_{pd.Timestamp.now().strftime('%Y%m%d_%H%M%S')}.xlsx",
                mime="application/vnd.openxmlformats-officedocument.spreadsheetml.sheet"
            )
    
    except Exception as e:
        st.error(f"Error exporting data: {str(e)}")

def download_file(filename):
    """Download file from MinIO"""
    try:
        with st.spinner(f"Downloading {filename}..."):
            minio_utils = MinIOUtils(st.session_state.minio_config)
            success, data, message = minio_utils.download_data(filename)
            
            if success:
                # Determine MIME type
                if filename.endswith('.parquet'):
                    mime_type = "application/octet-stream"
                elif filename.endswith('.csv'):
                    mime_type = "text/csv"
                else:
                    mime_type = "application/octet-stream"
                
                st.download_button(
                    label=f"📥 Download {filename}",
                    data=data,
                    file_name=filename,
                    mime=mime_type
                )
            else:
                st.error(f"Failed to download: {message}")
    
    except Exception as e:
        st.error(f"Error downloading file: {str(e)}")

def delete_file(filename):
    """Delete file from MinIO"""
    if st.button(f"⚠️ Confirm deletion of {filename}", type="secondary", key=f"confirm_delete_{filename}"):
        try:
            minio_utils = MinIOUtils(st.session_state.minio_config)
            success, message = minio_utils.delete_file(filename)
            
            if success:
                st.success(f"✅ {message}")
                # Clear file list to force refresh
                st.session_state.file_list = None
                st.rerun()
            else:
                st.error(f"❌ {message}")
        
        except Exception as e:
            st.error(f"❌ Error deleting file: {str(e)}")

def show_data_analysis():
    """Show data analysis results"""
    try:
        with st.spinner("Analyzing data..."):
            analysis = st.session_state.query_engine.analyze_data()
        
        if analysis:
            st.subheader("📈 Data Analysis")
            
            # Basic statistics
            if 'basic_stats' in analysis:
                st.subheader("Basic Statistics")
                stats = analysis['basic_stats']
                
                col1, col2, col3, col4 = st.columns(4)
                with col1:
                    st.metric("Total Rows", f"{stats.get('total_rows', 0):,}")
                with col2:
                    st.metric("Unique Topics", stats.get('unique_topics', 0))
                with col3:
                    if stats.get('earliest_timestamp'):
                        st.metric("Earliest Message", stats['earliest_timestamp'])
                with col4:
                    if stats.get('latest_timestamp'):
                        st.metric("Latest Message", stats['latest_timestamp'])
            
            # Topic distribution
            if 'topic_distribution' in analysis and analysis['topic_distribution']:
                st.subheader("Message Distribution by Topic")
                topic_df = pd.DataFrame(analysis['topic_distribution'])
                st.bar_chart(topic_df.set_index('topic')['message_count'])
            
            # Partition distribution
            if 'partition_distribution' in analysis and analysis['partition_distribution']:
                st.subheader("Message Distribution by Partition")
                partition_df = pd.DataFrame(analysis['partition_distribution'])
                st.bar_chart(partition_df.set_index('partition')['message_count'])
        
        else:
            st.warning("No analysis data available.")
    
    except Exception as e:
        st.error(f"Error analyzing data: {str(e)}")

def convert_csv_to_parquet(csv_filename):
    """Convert CSV file to Parquet format"""
    try:
        with st.spinner(f"Converting {csv_filename} to Parquet..."):
            minio_utils = MinIOUtils(st.session_state.minio_config)
            
            # Download CSV file
            success, csv_data, message = minio_utils.download_data(csv_filename)
            
            if not success:
                st.error(f"❌ Failed to download CSV: {message}")
                return
            
            # Read CSV data into DataFrame
            import io
            csv_stream = io.StringIO(csv_data.decode('utf-8'))
            df = pd.read_csv(csv_stream)
            
            if df.empty:
                st.error("❌ CSV file is empty")
                return
            
            # Create Parquet filename
            parquet_filename = csv_filename.replace('.csv', '.parquet')
            
            # Convert to Parquet
            parquet_buffer = io.BytesIO()
            df.to_parquet(parquet_buffer, index=False, engine='pyarrow')
            parquet_data = parquet_buffer.getvalue()
            
            # Upload Parquet file to MinIO
            upload_success, upload_message = minio_utils.upload_data(
                parquet_data, 
                parquet_filename,
                content_type='application/octet-stream'
            )
            
            if upload_success:
                st.success(f"✅ Successfully converted to Parquet: {upload_message}")
                st.info("🔄 Refreshing file list...")
                
                # Clear file list to force refresh
                st.session_state.file_list = None
                st.rerun()
            else:
                st.error(f"❌ Failed to upload Parquet: {upload_message}")
                
    except Exception as e:
        st.error(f"❌ Error converting CSV to Parquet: {str(e)}")

if __name__ == "__main__":
    show_query_page()
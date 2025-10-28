import streamlit as st
import sys
import os
from pathlib import Path

# Add src to path
sys.path.append(str(Path(__file__).parent / "src"))

# Configure Streamlit page
st.set_page_config(
    page_title="Kafka Topic to File",
    page_icon="📊",
    layout="wide",
    initial_sidebar_state="expanded"
)

# Import pages
from src.pages.configuration import show_configuration_page
from src.pages.query import show_query_page

def main():
    """Main application function"""
    
    # Sidebar navigation
    with st.sidebar:
        st.title("📊 Kafka Topic to File")
        st.markdown("---")
        
        # Navigation
        page = st.radio(
            "Navigation:",
            ["🧩 Configuration", "🔍 Query & Explore"],
            key="navigation"
        )
        
        st.markdown("---")
        
        # App information
        with st.expander("ℹ️ About This App"):
            st.markdown("""
            **Kafka Topic to File Streamlit App**
            
            This application helps you:
            
            🔗 **Configuration:**
            - Connect to Kafka Confluent topics
            - Configure MinIO storage
            - Process and save data as CSV/Parquet
            
            🔍 **Query & Explore:**
            - Browse stored files in MinIO
            - Execute SQL queries on Parquet data
            - Export query results
            
            **Tech Stack:**
            - Streamlit for UI
            - Confluent Kafka for data consumption
            - MinIO for file storage
            - DuckDB for SQL queries
            """)
        
        # Connection status
        st.subheader("📡 Connection Status")
        
        # Kafka status
        kafka_status = st.session_state.get('kafka_connected', False)
        st.markdown(
            f"**Kafka:** {'🟢 Connected' if kafka_status else '🔴 Not Connected'}"
        )
        
        # MinIO status
        minio_status = st.session_state.get('minio_connected', False)
        st.markdown(
            f"**MinIO:** {'🟢 Connected' if minio_status else '🔴 Not Connected'}"
        )
        
        # Current file status (for query page)
        current_file = st.session_state.get('current_file', None)
        if current_file:
            st.markdown(f"**Loaded File:** {current_file}")
        
        st.markdown("---")
        
        # Quick actions
        st.subheader("⚡ Quick Actions")
        
        if st.button("🔄 Reset All Connections"):
            # Clear connection states
            for key in ['kafka_connected', 'minio_connected', 'kafka_config', 'minio_config']:
                if key in st.session_state:
                    del st.session_state[key]
            st.success("All connections reset!")
            st.rerun()
        
        if st.button("🧹 Clear Cache"):
            # Clear cached data
            cache_keys = ['file_list', 'available_topics', 'current_file', 'query_history']
            for key in cache_keys:
                if key in st.session_state:
                    del st.session_state[key]
            st.success("Cache cleared!")
            st.rerun()
    
    # Main content area
    if page == "🧩 Configuration":
        show_configuration_page()
    elif page == "🔍 Query & Explore":
        show_query_page()

if __name__ == "__main__":
    main()
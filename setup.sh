#!/bin/bash

# Kafka Topic to File Streamlit App
# Quick setup script

echo "🚀 Setting up Kafka Topic to File Streamlit App..."

# Check Python version
python_version=$(python --version 2>&1)
echo "✅ Python version: $python_version"

# Create virtual environment
echo "📦 Creating virtual environment..."
python -m venv venv

# Activate virtual environment
echo "🔧 Activating virtual environment..."
if [[ "$OSTYPE" == "msys" ]]; then
    source venv/Scripts/activate
else
    source venv/bin/activate
fi

# Install dependencies
echo "📥 Installing dependencies..."
pip install -r requirements.txt

# Create .env file if it doesn't exist
if [ ! -f .env ]; then
    echo "📝 Creating .env file..."
    cp .env.template .env
    echo "⚠️  Please edit .env file with your Kafka and MinIO configurations"
fi

# Create temp directory
echo "📁 Creating temp directory..."
mkdir -p temp

echo "✅ Setup completed!"
echo ""
echo "Next steps:"
echo "1. Edit .env file with your configurations"
echo "2. Run: streamlit run main.py"
echo "3. Open http://localhost:8501 in your browser"
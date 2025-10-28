@echo off
REM Kafka Topic to File Streamlit App
REM Quick setup script for Windows

echo 🚀 Setting up Kafka Topic to File Streamlit App...

REM Check Python version
python --version
if %errorlevel% neq 0 (
    echo ❌ Python not found. Please install Python 3.10 or higher.
    pause
    exit /b 1
)
echo ✅ Python is installed

REM Create virtual environment
echo 📦 Creating virtual environment...
python -m venv venv
if %errorlevel% neq 0 (
    echo ❌ Failed to create virtual environment
    pause
    exit /b 1
)

REM Activate virtual environment
echo 🔧 Activating virtual environment...
call venv\Scripts\activate.bat

REM Install dependencies
echo 📥 Installing dependencies...
pip install -r requirements.txt
if %errorlevel% neq 0 (
    echo ❌ Failed to install dependencies
    pause
    exit /b 1
)

REM Create .env file if it doesn't exist
if not exist .env (
    echo 📝 Creating .env file...
    copy .env.template .env
    echo ⚠️  Please edit .env file with your Kafka and MinIO configurations
)

REM Create temp directory
echo 📁 Creating temp directory...
if not exist temp mkdir temp

echo ✅ Setup completed!
echo.
echo Next steps:
echo 1. Edit .env file with your configurations
echo 2. Run: streamlit run main.py
echo 3. Open http://localhost:8501 in your browser
echo.
pause
@echo off
echo =====================================================
echo   GOLDEN PASS — Multi-Stage FIFO Booking System
echo =====================================================
echo.

REM Check Python
python --version >nul 2>&1
if errorlevel 1 (
    echo ERROR: Python not found. Please install Python 3.11+
    pause
    exit /b 1
)

REM Install dependencies
echo [1/2] Installing dependencies...
pip install -r requirements.txt -q
if errorlevel 1 (
    echo ERROR: Failed to install dependencies.
    pause
    exit /b 1
)

REM Start server
echo [2/2] Starting FastAPI server...
echo.
echo  User App     : http://localhost:8000
echo  Admin Panel  : http://localhost:8000/admin
echo  API Docs     : http://localhost:8000/docs
echo.
echo Press Ctrl+C to stop the server.
echo =====================================================
echo.
cd backend
uvicorn server:app --host 0.0.0.0 --port 8000 --reload

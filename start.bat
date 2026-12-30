@echo off
chcp 65001 >nul
cd /d "%~dp0"

where python >nul 2>nul
if errorlevel 1 (
  echo 未找到 Python，请先安装 Python 3.9+ 并勾选 "Add Python to PATH"
  pause
  exit /b 1
)

python -c "import flask" >nul 2>nul
if errorlevel 1 (
  echo 首次运行：正在安装依赖 Flask（国内可先执行 set PIP_INDEX_URL=https://pypi.tuna.tsinghua.edu.cn/simple）...
  python -m pip install -r requirements.txt
  if errorlevel 1 (
    echo 依赖安装失败，请检查网络后重试
    pause
    exit /b 1
  )
)

python app.py
if errorlevel 1 pause

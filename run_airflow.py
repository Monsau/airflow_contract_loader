#!/usr/bin/env python3
"""
Standalone Airflow Test Runner
==============================

Run Airflow standalone with our dual repository management DAG for testing.
"""

import os
import sys
import subprocess
import time
from pathlib import Path

def setup_airflow_home():
    """Set up Airflow home directory."""
    print("🏠 Setting up Airflow Home")
    print("=" * 50)
    
    # Set AIRFLOW_HOME to current directory
    airflow_home = Path.cwd() / 'airflow_home'
    airflow_home.mkdir(exist_ok=True)
    
    os.environ['AIRFLOW_HOME'] = str(airflow_home)
    print(f"✅ AIRFLOW_HOME set to: {airflow_home}")
    
    # Create required directories
    (airflow_home / 'dags').mkdir(exist_ok=True)
    (airflow_home / 'plugins').mkdir(exist_ok=True)
    (airflow_home / 'logs').mkdir(exist_ok=True)
    
    return airflow_home

def copy_dag_files(airflow_home):
    """Copy our DAG and plugin files to Airflow."""
    print("\n📂 Copying DAG Files")
    print("=" * 50)
    
    # Copy DAG file
    dag_source = Path('dags/git_tag_monitor_dag.py')
    dag_dest = airflow_home / 'dags/git_tag_monitor_dag.py'
    
    if dag_source.exists():
        import shutil
        shutil.copy2(dag_source, dag_dest)
        print(f"✅ Copied DAG: {dag_source} → {dag_dest}")
    else:
        print(f"❌ DAG not found: {dag_source}")
        return False
    
    # Copy plugin file
    plugin_source = Path('plugins/git_tag_sensor.py')
    plugin_dest = airflow_home / 'plugins/git_tag_sensor.py'
    
    if plugin_source.exists():
        shutil.copy2(plugin_source, plugin_dest)
        print(f"✅ Copied Plugin: {plugin_source} → {plugin_dest}")
    else:
        print(f"❌ Plugin not found: {plugin_source}")
        return False
    
    return True

def install_airflow():
    """Install Airflow if not present."""
    print("\n⚙️ Installing Airflow")
    print("=" * 50)
    
    try:
        # Check if airflow is already installed
        result = subprocess.run(['airflow', 'version'], 
                              capture_output=True, text=True, timeout=10)
        if result.returncode == 0:
            print("✅ Airflow already installed")
            print(f"Version: {result.stdout.strip()}")
            return True
    except (FileNotFoundError, subprocess.TimeoutExpired):
        pass
    
    print("📦 Installing Apache Airflow...")
    
    # Install Airflow with constraints
    install_cmd = [
        sys.executable, '-m', 'pip', 'install',
        'apache-airflow==2.7.3',
        '--constraint', 
        'https://raw.githubusercontent.com/apache/airflow/constraints-2.7.3/constraints-3.11.txt'
    ]
    
    try:
        result = subprocess.run(install_cmd, timeout=300)  # 5 minute timeout
        if result.returncode == 0:
            print("✅ Airflow installed successfully")
            return True
        else:
            print("❌ Airflow installation failed")
            return False
    except subprocess.TimeoutExpired:
        print("❌ Airflow installation timed out")
        return False

def initialize_airflow():
    """Initialize Airflow database."""
    print("\n🗄️ Initializing Airflow Database")
    print("=" * 50)
    
    try:
        result = subprocess.run(['airflow', 'db', 'init'], 
                              timeout=120)  # 2 minute timeout
        if result.returncode == 0:
            print("✅ Airflow database initialized")
            return True
        else:
            print("❌ Database initialization failed")
            return False
    except subprocess.TimeoutExpired:
        print("❌ Database initialization timed out")
        return False

def create_admin_user():
    """Create admin user for Airflow."""
    print("\n👤 Creating Admin User")
    print("=" * 50)
    
    cmd = [
        'airflow', 'users', 'create',
        '--username', 'admin',
        '--firstname', 'Admin',
        '--lastname', 'User',
        '--role', 'Admin',
        '--email', 'admin@example.com',
        '--password', 'admin'
    ]
    
    try:
        result = subprocess.run(cmd, timeout=30)
        if result.returncode == 0:
            print("✅ Admin user created")
            print("Username: admin")
            print("Password: admin")
            return True
        else:
            print("⚠️ User creation failed (might already exist)")
            return True  # Continue anyway
    except subprocess.TimeoutExpired:
        print("❌ User creation timed out")
        return False

def start_airflow_standalone():
    """Start Airflow in standalone mode."""
    print("\n🚀 Starting Airflow Standalone")
    print("=" * 50)
    
    print("Starting Airflow webserver and scheduler...")
    print("This will start on http://localhost:8080")
    print("Username: admin")
    print("Password: admin")
    print("\nPress Ctrl+C to stop")
    
    try:
        # Start Airflow standalone (combines webserver + scheduler)
        subprocess.run(['airflow', 'standalone'])
    except KeyboardInterrupt:
        print("\n🛑 Airflow stopped by user")
    except Exception as e:
        print(f"\n❌ Airflow failed to start: {e}")

def main():
    """Run the complete Airflow setup and start."""
    print("🎯 Airflow Standalone Test Runner")
    print("=" * 60)
    print("Setting up Airflow to test dual repository management DAG")
    
    try:
        # Setup steps
        airflow_home = setup_airflow_home()
        
        if not copy_dag_files(airflow_home):
            print("❌ Failed to copy DAG files")
            return False
        
        if not install_airflow():
            print("❌ Failed to install Airflow")
            return False
        
        if not initialize_airflow():
            print("❌ Failed to initialize Airflow")
            return False
        
        if not create_admin_user():
            print("❌ Failed to create admin user")
            return False
        
        print("\n" + "=" * 60)
        print("🎉 AIRFLOW SETUP COMPLETE!")
        print("=" * 60)
        print("✅ Airflow installed and configured")
        print("✅ DAG and plugin files copied")
        print("✅ Database initialized")
        print("✅ Admin user created")
        print("\n🌐 Web Interface: http://localhost:8080")
        print("👤 Username: admin")
        print("🔑 Password: admin")
        print("\nStarting Airflow...")
        
        # Start Airflow
        start_airflow_standalone()
        
        return True
        
    except Exception as e:
        print(f"\n❌ Setup failed: {e}")
        import traceback
        traceback.print_exc()
        return False

if __name__ == "__main__":
    success = main()
    sys.exit(0 if success else 1)
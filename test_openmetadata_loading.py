#!/usr/bin/env python3
"""
Test script for OpenMetadata contract loading
"""
import sys
import os

# Add paths for module resolution
sys.path.insert(0, '/opt/airflow/workspace/openmetadata-data-contract-loader')
sys.path.insert(0, '/opt/airflow/workspace/openmetadata-data-contract-loader/src')

def test_openmetadata_loading():
    print("🔍 Testing OpenMetadata contract loading...")
    
    try:
        # Test imports
        print("📦 Testing module imports...")
        from config.settings import Config
        print("✅ config.settings imported successfully")
        
        from core.loader import DataContractLoader
        print("✅ core.loader imported successfully")
        
        import tqdm
        print(f"✅ tqdm imported successfully, version: {tqdm.__version__}")
        
        # Initialize configuration
        config = Config()
        print(f"⚙️ Configuration loaded - OpenMetadata host: {config.openmetadata_host}")
        
        # Initialize loader
        loader = DataContractLoader(config)
        print("✅ DataContractLoader created successfully")
        
        # Check contracts directory
        contracts_path = '/opt/airflow/workspace/openmetadata-data-contract-loader/data/contracts'
        if os.path.exists(contracts_path):
            contracts = [f for f in os.listdir(contracts_path) if f.endswith('.yaml')]
            print(f"📋 Found {len(contracts)} contract files: {contracts}")
            
            # Try to load first contract as test
            if contracts:
                first_contract = os.path.join(contracts_path, contracts[0])
                print(f"🧪 Testing contract loading with: {first_contract}")
                
                # Check contract file content
                with open(first_contract, 'r') as f:
                    content = f.read()
                    print(f"📄 Contract file size: {len(content)} bytes")
                
                # Attempt loading
                result = loader.load_contract(first_contract)
                print(f"✅ Contract loading result: {result}")
            else:
                print("❌ No contract files found")
        else:
            print(f"❌ Contracts directory not found: {contracts_path}")
            
    except Exception as e:
        import traceback
        print(f"❌ Error: {str(e)}")
        print("🔍 Traceback:")
        traceback.print_exc()

if __name__ == "__main__":
    test_openmetadata_loading()
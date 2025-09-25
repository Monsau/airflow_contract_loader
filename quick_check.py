#!/usr/bin/env python3
"""
Quick Dual Repository Syntax Check
==================================

Fast syntax validation for the dual repository management features.
"""

import ast
import sys
import os

def check_dag_syntax():
    """Check DAG file syntax without importing Airflow."""
    print("🔍 Checking DAG syntax...")
    
    dag_file = r'c:\projets\airflow_git\dags\git_tag_monitor_dag.py'
    
    try:
        with open(dag_file, 'r', encoding='utf-8') as f:
            content = f.read()
        
        # Parse the AST to check syntax
        ast.parse(content)
        print("✅ Python syntax is valid")
        
        # Check for dual repository components
        checks = [
            ('CONTRACT_LOADER_REPO_URL', 'Contract loader repo URL variable'),
            ('CONTRACT_LOADER_CLONE_PATH', 'Contract loader clone path variable'),
            ('clone_or_update_contract_loader', 'Contract loader cloning function'),
            ('clone_contract_loader', 'Contract loader task'),
            ('contract_loader_repo_url', 'Repo URL parameter'),
            ('contract_loader_clone_path', 'Clone path parameter'),
        ]
        
        for check_item, description in checks:
            if check_item in content:
                print(f"✅ {description} found")
            else:
                print(f"❌ {description} missing")
                return False
        
        # Check task dependencies
        if 'clone_contract_loader_task' in content and 'clone_repository_task >> clone_contract_loader_task >> contract_loader_task' in content:
            print("✅ Task dependencies include contract loader cloning")
        else:
            print("❌ Task dependencies missing contract loader cloning")
            return False
            
        return True
        
    except SyntaxError as e:
        print(f"❌ Syntax error: {e}")
        return False
    except Exception as e:
        print(f"❌ Error: {e}")
        return False

def check_parameter_count():
    """Check that COMMON_PARAMS has the expected parameters."""
    print("\n🔍 Checking parameter configuration...")
    
    dag_file = r'c:\projets\airflow_git\dags\git_tag_monitor_dag.py'
    
    try:
        with open(dag_file, 'r', encoding='utf-8') as f:
            content = f.read()
        
        # Count expected parameters
        expected_params = [
            'git_repo_url',
            'git_repo_type', 
            'git_clone_path',
            'git_access_token',
            'tag_pattern',
            'clone_depth',
            'contract_loader_repo_url',
            'contract_loader_clone_path',
            'contract_loader_access_token',
            'contract_loader_tag_pattern',
            'contract_loader_path',
            'contract_loader_venv',
            'scan_root_domains',
            'contracts_subdir',
            'openmetadata_host',
            'openmetadata_token',
            'db_user',
            'db_password'
        ]
        
        found_params = 0
        missing_params = []
        
        for param in expected_params:
            if f"'{param}':" in content:
                found_params += 1
                print(f"✅ {param}")
            else:
                missing_params.append(param)
                print(f"❌ {param}")
        
        print(f"\nFound {found_params}/{len(expected_params)} parameters")
        
        if missing_params:
            print(f"Missing: {', '.join(missing_params)}")
            return False
        
        return True
        
    except Exception as e:
        print(f"❌ Error checking parameters: {e}")
        return False

def main():
    """Run quick validation."""
    print("🚀 Quick Dual Repository Validation")
    print("=" * 50)
    
    results = []
    results.append(check_dag_syntax())
    results.append(check_parameter_count())
    
    print("\n" + "=" * 50)
    print("📊 SUMMARY")
    print("=" * 50)
    
    passed = sum(results)
    total = len(results)
    
    if passed == total:
        print(f"🎉 ALL {total} CHECKS PASSED!")
        print("✅ Dual repository management is ready")
        return True
    else:
        print(f"⚠️  {passed}/{total} checks passed")
        return False

if __name__ == "__main__":
    success = main()
    sys.exit(0 if success else 1)
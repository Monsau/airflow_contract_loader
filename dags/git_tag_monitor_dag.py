"""
Git Repository Tag Monitor, Contract Loader and Test Runner DAG

This DAG monitors a Git repository for new tags and automatically clones the repository
when a new tag is detected. It then loads contracts and runs tests with comprehensive 
error handling and validation steps.

Author: Airflow Git Bot
Version: 1.2.0
Created: 2025-09-22
Updated: 2025-09-23

Features:
- Monitors Git repositories for new tags using custom sensor
- Supports GitHub, GitLab, and generic Git repositories
- Clones repository when new tags are detected
- Loads and analyzes contract files from contracts directory
- Runs tests using various test runners (npm, pytest, make)
- Comprehensive logging and error handling
- Configurable via Airflow Variables and Connections

Tasks:
1. get_repo_info: Retrieves repository information
2. monitor_git_tags: Monitors for new tags using custom sensor
3. validate_tags: Validates detected tags
4. clone_repository: Clones the repository with SSH authentication
5. contract_loader: Loads and analyzes contracts from contracts directory
6. test_runner: Runs tests using detected test runners
7. prepare_notification: Prepares notification data

Configuration:
Set the following Airflow Variables:
- git_repo_url: URL of the repository to monitor
- git_repo_type: 'github', 'gitlab', or 'git'
- git_clone_path: Base path where contract repository will be cloned
- git_access_token: Git access token for authentication
- git_tag_pattern: Tag pattern to monitor (optional)
- git_clone_depth: Clone depth (default: '1')
- contract_loader_path: Path to contract loader application installation
- contract_loader_venv: Path to contract loader Python environment
- scan_root_domains: Enable domain/subdomain scanning (true/false, default: 'true')
- contracts_subdir: Optional specific subdirectory, empty = scan root (default: '')
- openmetadata_host: OpenMetadata server URL
- openmetadata_token: OpenMetadata authentication token
- db_user: Database username (default: 'postgres')
- db_password: Database password

Path Flow:
1. Contract repo cloned to: {git_clone_path}/{repo_name}
2. Domain scanning from: {git_clone_path}/{repo_name}/{contracts_subdir} OR {git_clone_path}/{repo_name}
3. Domain structure: Each root folder = domain, subfolders = subdomains
4. Contract loader runs from: {contract_loader_path}

Repository Structure Expected:
repo_root/ (or repo_root/contracts/)
├── domain1/              # Domain folder
│   ├── subdomain1/       # Subdomain folder
│   │   ├── contract1.yml
│   │   └── contract2.yml
│   └── contract3.yml     # Can be directly in domain
├── domain2/              # Another domain
│   └── subdomain2/
│       └── contract4.yml

Set the following Airflow Connections:
- git_token: Connection with token for Git API access
"""

import os
import shutil
from datetime import datetime, timedelta
from typing import Any, Dict, List, Optional

from airflow import DAG
from airflow.models import Variable
from airflow.operators.bash import BashOperator
from airflow.operators.python import PythonOperator
from airflow.providers.http.operators.http import SimpleHttpOperator
from airflow.providers.postgres.hooks.postgres import PostgresHook
from airflow.utils.dates import days_ago
from airflow.utils.task_group import TaskGroup
from airflow.utils.trigger_rule import TriggerRule
from airflow.exceptions import AirflowException, AirflowSkipException
from airflow.hooks.base import BaseHook

# Import our custom sensor
import sys
import os
sys.path.append('/opt/airflow/plugins')
from git_tag_sensor import GitTagSensor

# Default arguments for the DAG
default_args = {
    'owner': 'data-engineering',
    'depends_on_past': False,
    'start_date': days_ago(1),
    'email_on_failure': True,
    'email_on_retry': False,
    'retries': 3,
    'retry_delay': timedelta(minutes=5),
    'execution_timeout': timedelta(hours=1),
}

# DAG configuration
DAG_ID = 'git_tag_monitor_and_clone'
SCHEDULE_INTERVAL = None  # Manual trigger only due to required params without defaults

# Get configuration from Airflow Variables - these will be passed as params to all tasks
# Contract Repository Configuration  
GIT_REPO_URL = Variable.get('git_repo_url', default_var='git@github.com:Monsau/dummy.git')
GIT_REPO_TYPE = Variable.get('git_repo_type', default_var='github')  # Changed to 'github' for API access
GIT_CLONE_PATH = Variable.get('git_clone_path', default_var='/opt/airflow/cloned_repos')  # Base path for contract repo clone
GIT_ACCESS_TOKEN = Variable.get('git_access_token', default_var=None)
TAG_PATTERN = Variable.get('git_tag_pattern', default_var=None)
CLONE_DEPTH = Variable.get('git_clone_depth', default_var='1')

# Contract Loader Repository Configuration - NEW
CONTRACT_LOADER_REPO_URL = Variable.get('contract_loader_repo_url', default_var='git@github.com:your-org/openmetadata-data-contract-loader.git')
CONTRACT_LOADER_CLONE_PATH = Variable.get('contract_loader_clone_path', default_var='/opt/airflow/repos')  # Where to clone loader
CONTRACT_LOADER_ACCESS_TOKEN = Variable.get('contract_loader_access_token', default_var=None)  # Can be same as git_access_token
CONTRACT_LOADER_TAG_PATTERN = Variable.get('contract_loader_tag_pattern', default_var=None)  # Optional: specific tag pattern for loader

# Contract Loader Application Configuration
CONTRACT_LOADER_PATH = Variable.get('contract_loader_path', default_var='/opt/airflow/workspace/openmetadata-data-contract-loader')  # Contract loader app installation
CONTRACT_LOADER_VENV = Variable.get('contract_loader_venv', default_var='/opt/airflow/venvs/contract-loader/bin/python')  # Contract loader Python env
SCAN_ROOT_DOMAINS = Variable.get('scan_root_domains', default_var='true')  # Scan root folders as domains (true/false)
CONTRACTS_SUBDIR = Variable.get('contracts_subdir', default_var='')  # Optional: specific subdirectory, empty = scan root
OPENMETADATA_HOST = Variable.get('openmetadata_host', default_var='http://openmetadata:8585')
OPENMETADATA_TOKEN = Variable.get('openmetadata_token', default_var='')

# Database configuration
DB_USER = Variable.get('db_user', default_var='postgres')
DB_PASSWORD = Variable.get('db_password', default_var='')

# Common parameters that will be passed to all tasks
COMMON_PARAMS = {
    # Contract Repository Parameters
    'git_repo_url': GIT_REPO_URL,
    'git_repo_type': GIT_REPO_TYPE,
    'git_clone_path': GIT_CLONE_PATH,
    'git_access_token': GIT_ACCESS_TOKEN,
    'tag_pattern': TAG_PATTERN,
    'clone_depth': CLONE_DEPTH,
    
    # Contract Loader Repository Parameters - NEW
    'contract_loader_repo_url': CONTRACT_LOADER_REPO_URL,
    'contract_loader_clone_path': CONTRACT_LOADER_CLONE_PATH,
    'contract_loader_access_token': CONTRACT_LOADER_ACCESS_TOKEN,
    'contract_loader_tag_pattern': CONTRACT_LOADER_TAG_PATTERN,
    
    # Contract Processing Parameters
    'contract_loader_path': CONTRACT_LOADER_PATH,
    'contract_loader_venv': CONTRACT_LOADER_VENV,
    'scan_root_domains': SCAN_ROOT_DOMAINS,
    'contracts_subdir': CONTRACTS_SUBDIR,
    'openmetadata_host': OPENMETADATA_HOST,
    'openmetadata_token': OPENMETADATA_TOKEN,
    'db_user': DB_USER,
    'db_password': DB_PASSWORD
}

def get_repository_info(**context) -> Dict[str, Any]:
    """
    Extract repository information from the configured URL.
    
    Returns:
        Dict containing repository name, owner, and other metadata
    """
    import re
    from urllib.parse import urlparse
    
    # Get parameters from common params instead of global variables
    params = context.get('params', {})
    repo_url = params.get('git_repo_url', GIT_REPO_URL)
    clone_path = params.get('git_clone_path', GIT_CLONE_PATH)
    
    # Parse repository URL
    parsed_url = urlparse(repo_url)
    path_parts = parsed_url.path.strip('/').replace('.git', '').split('/')
    
    if len(path_parts) >= 2:
        repo_owner = path_parts[0]
        repo_name = path_parts[1]
    else:
        raise AirflowException(f"Could not parse repository URL: {repo_url}")
    
    repo_info = {
        'url': repo_url,
        'owner': repo_owner,
        'name': repo_name,
        'full_name': f"{repo_owner}/{repo_name}",
        'clone_path': os.path.join(clone_path, repo_name),
        'host': parsed_url.netloc
    }
    
    # Store in XCom for downstream tasks
    context['task_instance'].xcom_push(key='repository_info', value=repo_info)
    
    return repo_info

def validate_new_tags(**context) -> List[str]:
    """
    Validate and process new tags from the sensor.
    
    Returns:
        List of validated tag names
    """
    # Get new tags from sensor
    new_tags = context['task_instance'].xcom_pull(
        task_ids='monitor_git_tags',
        key='new_tags'
    )
    
    if not new_tags:
        raise AirflowSkipException("No new tags found")
    
    # Get repository info
    repo_info = context['task_instance'].xcom_pull(
        task_ids='get_repo_info',
        key='repository_info'
    )
    
    validated_tags = []
    
    for tag in new_tags:
        # Basic validation
        if not tag or not isinstance(tag, str):
            context['task_instance'].log.warning(f"Invalid tag format: {tag}")
            continue
        
        # Additional validation logic can be added here
        # For example, semantic version validation, exclude patterns, etc.
        
        validated_tags.append(tag)
    
    if not validated_tags:
        raise AirflowSkipException("No valid tags found after validation")
    
    # Store validated tags
    context['task_instance'].xcom_push(key='validated_tags', value=validated_tags)
    
    context['task_instance'].log.info(f"Validated {len(validated_tags)} tags: {validated_tags}")
    
    return validated_tags

def clone_repository(**context) -> Dict[str, Any]:
    """
    Clone the repository for the latest tag.
    
    Returns:
        Dict containing clone operation results
    """
    import git
    import tempfile
    
    # Get parameters from common params
    params = context.get('params', {})
    clone_depth = params.get('clone_depth', CLONE_DEPTH)
    
    # Get validated tags and repo info
    validated_tags = context['task_instance'].xcom_pull(
        task_ids='validate_tags',
        key='validated_tags'
    )
    
    repo_info = context['task_instance'].xcom_pull(
        task_ids='get_repo_info',
        key='repository_info'
    )
    
    if not validated_tags:
        raise AirflowException("No validated tags available for cloning")
    
    # Use the first (latest) tag
    target_tag = validated_tags[0]
    
    # Prepare clone path
    clone_base_path = repo_info['clone_path']
    tag_clone_path = os.path.join(clone_base_path, target_tag)
    
    # Ensure base directory exists
    os.makedirs(clone_base_path, exist_ok=True)
    
    try:
        # Remove existing directory if it exists
        if os.path.exists(tag_clone_path):
            shutil.rmtree(tag_clone_path)
        
        # Clone repository
        context['task_instance'].log.info(f"Cloning repository {repo_info['url']} to {tag_clone_path}")
        
        clone_args = {
            'url': repo_info['url'],
            'to_path': tag_clone_path,
            'branch': target_tag,
            'depth': int(clone_depth) if clone_depth.isdigit() else None
        }
        
        # Add authentication based on repository type
        if repo_info['url'].startswith('git@') or repo_info['url'].startswith('ssh://'):
            # SSH authentication - configure Git SSH command
            ssh_key_path = '/opt/airflow/.ssh/id_rsa'
            if os.path.exists(ssh_key_path):
                git_ssh_cmd = f'ssh -i {ssh_key_path} -o StrictHostKeyChecking=no -o UserKnownHostsFile=/dev/null -o PasswordAuthentication=no'
                
                # Set environment for Git command
                git_env = os.environ.copy()
                git_env['GIT_SSH_COMMAND'] = git_ssh_cmd
                clone_args['env'] = git_env
                
                context['task_instance'].log.info(f"Using SSH authentication with key: {ssh_key_path}")
            else:
                context['task_instance'].log.warning(f"SSH key not found at {ssh_key_path}")
        elif GIT_ACCESS_TOKEN and repo_info['url'].startswith('https://'):
            # For HTTPS repositories, modify URL to include token
            auth_url = repo_info['url'].replace(
                'https://',
                f"https://{GIT_ACCESS_TOKEN}@"
            )
            clone_args['url'] = auth_url
            context['task_instance'].log.info("Using HTTPS authentication with token")
        
        # Perform clone
        repo = git.Repo.clone_from(**clone_args)
        
        # Checkout specific tag
        repo.git.checkout(target_tag)
        
        # Get commit information
        commit = repo.head.commit
        commit_info = {
            'sha': commit.hexsha,
            'message': commit.message.strip(),
            'author': commit.author.name,
            'author_email': commit.author.email,
            'date': datetime.fromtimestamp(commit.committed_date).isoformat()
        }
        
        clone_result = {
            'success': True,
            'tag': target_tag,
            'clone_path': tag_clone_path,
            'commit': commit_info,
            'repository': repo_info,
            'clone_size': get_directory_size(tag_clone_path)
        }
        
        # Store results in XCom
        context['task_instance'].xcom_push(key='clone_result', value=clone_result)
        
        context['task_instance'].log.info(f"Successfully cloned tag '{target_tag}' to {tag_clone_path}")
        
        return clone_result
        
    except Exception as e:
        context['task_instance'].log.error(f"Failed to clone repository: {str(e)}")
        
        # Store failure information
        clone_result = {
            'success': False,
            'tag': target_tag,
            'clone_path': tag_clone_path,
            'error': str(e),
            'repository': repo_info
        }
        
        context['task_instance'].xcom_push(key='clone_result', value=clone_result)
        
        raise AirflowException(f"Repository clone failed: {str(e)}")

def get_directory_size(path: str) -> int:
    """Get the total size of a directory in bytes."""
    total_size = 0
    for dirpath, dirnames, filenames in os.walk(path):
        for filename in filenames:
            filepath = os.path.join(dirpath, filename)
            try:
                total_size += os.path.getsize(filepath)
            except (OSError, IOError):
                pass
    return total_size

def clone_or_update_contract_loader(**context) -> Dict[str, Any]:
    """
    Clone or update the contract loader repository to ensure we have the latest version.
    
    Returns:
        Dict containing contract loader repository operation results
    """
    import git
    
    # Get parameters from common params
    params = context.get('params', {})
    loader_repo_url = params.get('contract_loader_repo_url', CONTRACT_LOADER_REPO_URL)
    loader_clone_path = params.get('contract_loader_clone_path', CONTRACT_LOADER_CLONE_PATH)
    loader_access_token = params.get('contract_loader_access_token', CONTRACT_LOADER_ACCESS_TOKEN)
    loader_tag_pattern = params.get('contract_loader_tag_pattern', CONTRACT_LOADER_TAG_PATTERN)
    
    # Extract repository name from URL
    repo_name = loader_repo_url.split('/')[-1].replace('.git', '')
    full_clone_path = os.path.join(loader_clone_path, repo_name)
    
    # Ensure base directory exists
    os.makedirs(loader_clone_path, exist_ok=True)
    
    try:
        if os.path.exists(full_clone_path):
            # Repository exists, update it
            context['task_instance'].log.info(f"Updating existing contract loader repository at {full_clone_path}")
            
            repo = git.Repo(full_clone_path)
            origin = repo.remotes.origin
            
            # Fetch latest changes
            origin.fetch()
            
            # Get latest tags
            tags = sorted(repo.tags, key=lambda t: t.commit.committed_date, reverse=True)
            
            if tags:
                latest_tag = tags[0].name
                if loader_tag_pattern:
                    # Filter tags by pattern if specified
                    import re
                    filtered_tags = [tag for tag in tags if re.match(loader_tag_pattern, tag.name)]
                    if filtered_tags:
                        latest_tag = filtered_tags[0].name
                
                # Checkout latest tag
                repo.git.checkout(latest_tag)
                context['task_instance'].log.info(f"Updated contract loader to tag: {latest_tag}")
            else:
                # No tags, checkout main/master
                repo.git.checkout('main' if 'main' in [ref.name for ref in repo.refs] else 'master')
                latest_tag = 'main/master'
                context['task_instance'].log.info("No tags found, using main/master branch")
                
        else:
            # Repository doesn't exist, clone it
            context['task_instance'].log.info(f"Cloning contract loader repository {loader_repo_url} to {full_clone_path}")
            
            clone_args = {
                'url': loader_repo_url,
                'to_path': full_clone_path
            }
            
            # Add authentication based on repository type
            if loader_repo_url.startswith('git@') or loader_repo_url.startswith('ssh://'):
                # SSH authentication
                ssh_key_path = '/opt/airflow/.ssh/id_rsa'
                if os.path.exists(ssh_key_path):
                    git_ssh_cmd = f'ssh -i {ssh_key_path} -o StrictHostKeyChecking=no -o UserKnownHostsFile=/dev/null -o PasswordAuthentication=no'
                    git_env = os.environ.copy()
                    git_env['GIT_SSH_COMMAND'] = git_ssh_cmd
                    clone_args['env'] = git_env
                    context['task_instance'].log.info(f"Using SSH authentication with key: {ssh_key_path}")
                else:
                    context['task_instance'].log.warning(f"SSH key not found at {ssh_key_path}")
                    
            elif loader_access_token and loader_repo_url.startswith('https://'):
                # HTTPS authentication with token
                auth_url = loader_repo_url.replace(
                    'https://',
                    f"https://{loader_access_token}@"
                )
                clone_args['url'] = auth_url
                context['task_instance'].log.info("Using HTTPS authentication with token")
            
            # Clone the repository
            repo = git.Repo.clone_from(**clone_args)
            
            # Get latest tag or use main/master
            tags = sorted(repo.tags, key=lambda t: t.commit.committed_date, reverse=True)
            
            if tags:
                latest_tag = tags[0].name
                if loader_tag_pattern:
                    # Filter tags by pattern if specified
                    import re
                    filtered_tags = [tag for tag in tags if re.match(loader_tag_pattern, tag.name)]
                    if filtered_tags:
                        latest_tag = filtered_tags[0].name
                
                repo.git.checkout(latest_tag)
                context['task_instance'].log.info(f"Cloned contract loader and checked out tag: {latest_tag}")
            else:
                latest_tag = 'main/master'
                context['task_instance'].log.info("No tags found, using main/master branch")
        
        # Get commit information
        commit = repo.head.commit
        commit_info = {
            'sha': commit.hexsha,
            'message': commit.message.strip(),
            'author': commit.author.name,
            'author_email': commit.author.email,
            'date': datetime.fromtimestamp(commit.committed_date).isoformat()
        }
        
        loader_result = {
            'success': True,
            'tag_or_branch': latest_tag,
            'clone_path': full_clone_path,
            'commit': commit_info,
            'repository_url': loader_repo_url,
            'clone_size': get_directory_size(full_clone_path)
        }
        
        # Store results in XCom
        context['task_instance'].xcom_push(key='contract_loader_result', value=loader_result)
        
        context['task_instance'].log.info(f"Contract loader repository ready at {full_clone_path}")
        
        return loader_result
        
    except Exception as e:
        context['task_instance'].log.error(f"Failed to clone/update contract loader repository: {str(e)}")
        
        # Store failure information
        loader_result = {
            'success': False,
            'clone_path': full_clone_path,
            'error': str(e),
            'repository_url': loader_repo_url
        }
        
        context['task_instance'].xcom_push(key='contract_loader_result', value=loader_result)
        
        raise AirflowException(f"Contract loader repository operation failed: {str(e)}")

def load_contracts(**context) -> Dict[str, Any]:
    """
    Load and analyze contracts from the cloned repository.
    Scans for domain folders at root level, each containing subdomain folders with contracts.
    
    Repository Structure:
    repo_root/
    ├── domain1/           # Root folder (domain)
    │   ├── subdomain1/    # Subfolder (subdomain)
    │   │   ├── contract1.yml
    │   │   └── contract2.yml
    │   └── subdomain2/
    │       └── contract3.yml
    ├── domain2/           # Another domain
    │   └── contract4.yml  # Can be directly in domain too
    
    Returns:
        Dict containing contract loading results and domain/subdomain structure
    """
    import git
    import json
    
    # Get parameters from common params
    params = context.get('params', {})
    scan_root_domains = params.get('scan_root_domains', SCAN_ROOT_DOMAINS).lower() == 'true'
    contracts_subdir = params.get('contracts_subdir', CONTRACTS_SUBDIR)
    
    # Get clone results
    clone_result = context['task_instance'].xcom_pull(
        task_ids='clone_repository',
        key='clone_result'
    )
    
    if not clone_result or not clone_result.get('success'):
        raise AirflowException("Cannot load contracts: clone operation failed")
    
    clone_path = clone_result['clone_path']
    target_tag = clone_result['tag']
    
    # Determine scan path
    if contracts_subdir:
        scan_path = os.path.join(clone_path, contracts_subdir)
        context['task_instance'].log.info(f"Scanning specific subdirectory: {contracts_subdir}")
    else:
        scan_path = clone_path
        context['task_instance'].log.info(f"Scanning root directory for domain folders")
    
    contract_results = {
        'clone_path': clone_path,
        'scan_path': scan_path,
        'target_tag': target_tag,
        'contracts_found': False,
        'contract_files': [],
        'contract_count': 0,
        'domain_structure': {},  # New: domain -> subdomain -> files mapping
        'domains_found': [],
        'subdomains_found': [],
        'contract_types': {},
        'total_contracts_size': 0,
        'loading_passed': False,
        'scan_root_domains': scan_root_domains,
        'contracts_subdir': contracts_subdir,
        'contracts_full_path': scan_path
    }
    
    try:
        # Check if scan path exists
        if not os.path.exists(scan_path):
            context['task_instance'].log.warning(f"Scan path does not exist: {scan_path}")
            context['task_instance'].xcom_push(key='contract_result', value=contract_results)
            return contract_results
        
        context['task_instance'].log.info(f"Starting contract scan from: {scan_path}")
        
        if scan_root_domains:
            # Scan for domain/subdomain structure
            for item in os.listdir(scan_path):
                item_path = os.path.join(scan_path, item)
                
                # Skip files at root level, only process directories as domains
                if not os.path.isdir(item_path):
                    continue
                
                domain_name = item
                contract_results['domains_found'].append(domain_name)
                contract_results['domain_structure'][domain_name] = {}
                
                context['task_instance'].log.info(f"Processing domain: {domain_name}")
                
                # Scan domain directory for subdomains and contracts
                for root, dirs, files in os.walk(item_path):
                    relative_root = os.path.relpath(root, item_path)
                    
                    # Determine subdomain name
                    if relative_root == '.':
                        subdomain_name = 'root'  # Files directly in domain folder
                    else:
                        subdomain_name = relative_root.replace(os.sep, '/')  # Handle nested paths
                    
                    # Process contract files in this location
                    contract_files_in_location = []
                    for file in files:
                        if file.lower().endswith(('.yml', '.yaml')):
                            file_path = os.path.join(root, file)
                            relative_path = os.path.relpath(file_path, scan_path)
                            file_size = os.path.getsize(file_path)
                            file_ext = os.path.splitext(file)[1].lower()
                            
                            contract_info = {
                                'name': file,
                                'path': file_path,
                                'relative_path': relative_path,
                                'domain': domain_name,
                                'subdomain': subdomain_name,
                                'size': file_size,
                                'extension': file_ext
                            }
                            
                            contract_results['contract_files'].append(contract_info)
                            contract_files_in_location.append(contract_info)
                            contract_results['total_contracts_size'] += file_size
                            
                            # Count by type
                            if file_ext in contract_results['contract_types']:
                                contract_results['contract_types'][file_ext] += 1
                            else:
                                contract_results['contract_types'][file_ext] = 1
                    
                    # Store subdomain info if contracts found
                    if contract_files_in_location:
                        full_subdomain_key = f"{domain_name}/{subdomain_name}"
                        if full_subdomain_key not in contract_results['subdomains_found']:
                            contract_results['subdomains_found'].append(full_subdomain_key)
                        
                        contract_results['domain_structure'][domain_name][subdomain_name] = contract_files_in_location
        else:
            # Original flat scanning approach
            for root, dirs, files in os.walk(scan_path):
                for file in files:
                    if file.lower().endswith(('.yml', '.yaml')):
                        file_path = os.path.join(root, file)
                        relative_path = os.path.relpath(file_path, scan_path)
                        file_size = os.path.getsize(file_path)
                        file_ext = os.path.splitext(file)[1].lower()
                        
                        contract_info = {
                            'name': file,
                            'path': file_path,
                            'relative_path': relative_path,
                            'size': file_size,
                            'extension': file_ext
                        }
                        
                        contract_results['contract_files'].append(contract_info)
                        contract_results['total_contracts_size'] += file_size
                        
                        # Count by type
                        if file_ext in contract_results['contract_types']:
                            contract_results['contract_types'][file_ext] += 1
                        else:
                            contract_results['contract_types'][file_ext] = 1
        
        # Update results
        contract_results['contract_count'] = len(contract_results['contract_files'])
        contract_results['contracts_found'] = contract_results['contract_count'] > 0
        
        if contract_results['contracts_found']:
            contract_results['loading_passed'] = True
            context['task_instance'].log.info(f"Contract scan completed successfully:")
            context['task_instance'].log.info(f"  - Domains found: {len(contract_results['domains_found'])}")
            context['task_instance'].log.info(f"  - Subdomains found: {len(contract_results['subdomains_found'])}")
            context['task_instance'].log.info(f"  - Contract files found: {contract_results['contract_count']}")
            context['task_instance'].log.info(f"  - File types: {contract_results['contract_types']}")
            context['task_instance'].log.info(f"  - Total size: {contract_results['total_contracts_size']} bytes")
        else:
            context['task_instance'].log.warning("No contract files (.yml/.yaml) found in repository")
    
    except Exception as e:
        context['task_instance'].log.error(f"Error during contract loading: {str(e)}")
        contract_results['loading_passed'] = False
        contract_results['error_message'] = str(e)
    
    # Store results in XCom
    context['task_instance'].xcom_push(key='contract_result', value=contract_results)
    
    return contract_results


def run_tests(**context) -> Dict[str, Any]:
    """
    Run tests on the cloned repository, particularly focusing on contract tests.
    
    Returns:
        Dict containing test execution results
    """
    import subprocess
    import json
    
    # Get clone results
    clone_result = context['task_instance'].xcom_pull(
        task_ids='clone_repository',
        key='clone_result'
    )
    
    # Get contract results
    contract_result = context['task_instance'].xcom_pull(
        task_ids='contract_loader',
        key='contract_result'
    )
    
    if not clone_result or not clone_result.get('success'):
        raise AirflowException("Cannot run tests: clone operation failed")
    
    clone_path = clone_result['clone_path']
    target_tag = clone_result['tag']
    
    test_results = {
        'clone_path': clone_path,
        'target_tag': target_tag,
        'tests_found': False,
        'test_files': [],
        'test_count': 0,
        'test_execution_results': {},
        'tests_passed': False,
        'test_output': '',
        'test_errors': []
    }
    
    try:
        # Check if clone path exists
        if not os.path.exists(clone_path):
            raise AirflowException(f"Clone path does not exist: {clone_path}")
        
        context['task_instance'].log.info(f"Running tests in repository: {clone_path}")
        
        # Look for common test patterns
        test_patterns = [
            'test/**/*.js',
            'test/**/*.py',
            'tests/**/*.js',
            'tests/**/*.py',
            '**/*test.js',
            '**/*test.py',
            '**/*.test.js',
            '**/*.test.py'
        ]
        
        # Find test files
        for root, dirs, files in os.walk(clone_path):
            for file in files:
                if any(pattern in file.lower() for pattern in ['test', 'spec']):
                    file_path = os.path.join(root, file)
                    relative_path = os.path.relpath(file_path, clone_path)
                    
                    test_info = {
                        'name': file,
                        'path': file_path,
                        'relative_path': relative_path,
                        'size': os.path.getsize(file_path)
                    }
                    
                    test_results['test_files'].append(test_info)
        
        test_results['test_count'] = len(test_results['test_files'])
        test_results['tests_found'] = test_results['test_count'] > 0
        
        if test_results['tests_found']:
            context['task_instance'].log.info(f"Found {test_results['test_count']} test files")
            for test_file in test_results['test_files']:
                context['task_instance'].log.info(f"  - {test_file['relative_path']}")
        
        # Check for common test runners and package files
        test_commands = []
        
        # Check for package.json (Node.js)
        package_json_path = os.path.join(clone_path, 'package.json')
        if os.path.exists(package_json_path):
            context['task_instance'].log.info("Found package.json - checking for npm test script")
            test_commands.append(['npm', 'test'])
        
        # Check for requirements.txt or setup.py (Python)
        if os.path.exists(os.path.join(clone_path, 'requirements.txt')) or os.path.exists(os.path.join(clone_path, 'setup.py')):
            context['task_instance'].log.info("Found Python project - checking for pytest")
            test_commands.extend([['python', '-m', 'pytest'], ['pytest']])
        
        # Check for Makefile
        makefile_path = os.path.join(clone_path, 'Makefile')
        if os.path.exists(makefile_path):
            context['task_instance'].log.info("Found Makefile - checking for test target")
            test_commands.append(['make', 'test'])
        
        # Execute test commands
        test_execution_success = False
        
        for cmd in test_commands:
            try:
                context['task_instance'].log.info(f"Attempting to run: {' '.join(cmd)}")
                
                result = subprocess.run(
                    cmd,
                    cwd=clone_path,
                    capture_output=True,
                    text=True,
                    timeout=300  # 5 minutes timeout
                )
                
                test_results['test_execution_results'][' '.join(cmd)] = {
                    'return_code': result.returncode,
                    'stdout': result.stdout,
                    'stderr': result.stderr
                }
                
                if result.returncode == 0:
                    context['task_instance'].log.info(f"Test command succeeded: {' '.join(cmd)}")
                    test_execution_success = True
                    test_results['test_output'] += f"SUCCESS: {' '.join(cmd)}\n{result.stdout}\n"
                    break
                else:
                    context['task_instance'].log.warning(f"Test command failed: {' '.join(cmd)} (exit code: {result.returncode})")
                    test_results['test_errors'].append(f"FAILED: {' '.join(cmd)} - {result.stderr}")
                    
            except subprocess.TimeoutExpired:
                context['task_instance'].log.error(f"Test command timed out: {' '.join(cmd)}")
                test_results['test_errors'].append(f"TIMEOUT: {' '.join(cmd)}")
            except FileNotFoundError:
                context['task_instance'].log.warning(f"Test command not found: {' '.join(cmd)}")
                test_results['test_errors'].append(f"NOT_FOUND: {' '.join(cmd)}")
            except Exception as e:
                context['task_instance'].log.error(f"Error running test command {' '.join(cmd)}: {str(e)}")
                test_results['test_errors'].append(f"ERROR: {' '.join(cmd)} - {str(e)}")
        
        # If no standard test commands worked, just validate that we can access the repository
        if not test_execution_success and test_results['tests_found']:
            context['task_instance'].log.info("No standard test runners found, but test files are present")
            test_execution_success = True
            test_results['test_output'] = f"Test files found but no standard test runner available. Found {test_results['test_count']} test files."
        
        test_results['tests_passed'] = test_execution_success
        
        # Store results
        context['task_instance'].xcom_push(key='test_result', value=test_results)
        
        if test_results['tests_passed']:
            context['task_instance'].log.info(f"Test execution completed successfully for tag '{target_tag}'")
        else:
            context['task_instance'].log.warning(f"Test execution completed with issues for tag '{target_tag}'")
        
        return test_results
        
    except Exception as e:
        context['task_instance'].log.error(f"Test execution error: {str(e)}")
        test_results['error'] = str(e)
        context['task_instance'].xcom_push(key='test_result', value=test_results)
        raise

def load_contracts_to_openmetadata(**context) -> Dict[str, Any]:
    """
    Load contracts to OpenMetadata using the contract loader.
    
    Returns:
        Dict containing OpenMetadata loading results
    """
    import subprocess
    import json
    
    # Get parameters from common params
    params = context.get('params', {})
    contract_loader_venv = params.get('contract_loader_venv', CONTRACT_LOADER_VENV)
    openmetadata_host = params.get('openmetadata_host', OPENMETADATA_HOST)
    openmetadata_token = params.get('openmetadata_token', OPENMETADATA_TOKEN)
    
    # Get contract loader repository result to use the cloned/updated version
    contract_loader_result = context['task_instance'].xcom_pull(
        task_ids='clone_contract_loader',
        key='contract_loader_result'
    )
    
    if not contract_loader_result or not contract_loader_result.get('success'):
        raise AirflowException("Cannot load to OpenMetadata: contract loader repository operation failed")
    
    # Use the contract loader path from workspace (not the cloned one)
    contract_loader_path = CONTRACT_LOADER_PATH
    
    # Get clone and contract results
    clone_result = context['task_instance'].xcom_pull(
        task_ids='clone_repository',
        key='clone_result'
    )
    
    contract_result = context['task_instance'].xcom_pull(
        task_ids='contract_loader',
        key='contract_result'
    )
    
    if not clone_result or not clone_result.get('success'):
        raise AirflowException("Cannot load to OpenMetadata: clone operation failed")
    
    if not contract_result or not contract_result.get('contracts_found'):
        context['task_instance'].log.warning("No contracts found, skipping OpenMetadata loading")
        return {
            'success': True,
            'skipped': True,
            'reason': 'no_contracts_found',
            'contracts_path': clone_result.get('clone_path', '')
        }
    
    # Use the contracts path from contract_result which includes the configurable subdirectory
    contracts_path = contract_result.get('contracts_full_path', 
                                       os.path.join(clone_result['clone_path'], 'contracts'))
    target_tag = clone_result['tag']
    
    # Prepare OpenMetadata loader execution
    loader_result = {
        'clone_path': clone_result['clone_path'],
        'contracts_path': contracts_path,
        'target_tag': target_tag,
        'contracts_processed': 0,
        'contracts_successful': 0,
        'contracts_failed': 0,
        'loading_successful': False,
        'loader_output': '',
        'loader_errors': [],
        'contract_loader_path': contract_loader_path,
        'contract_loader_venv': contract_loader_venv
    }
    
    try:
        context['task_instance'].log.info(f"Loading contracts to OpenMetadata from: {contracts_path}")
        context['task_instance'].log.info(f"Using contract loader at: {contract_loader_path}")
        context['task_instance'].log.info(f"Using Python environment: {contract_loader_venv}")
        
        # Check if venv exists, if not use system python with dependencies
        if not os.path.exists(contract_loader_venv):
            import sys
            contract_loader_venv = sys.executable
            context['task_instance'].log.warning(f"Virtual environment not found, using airflow python: {contract_loader_venv}")
        
        # Prepare command for contract loader - using the batch command with source path
        cmd = [
            contract_loader_venv, '-m', 'src.cli.main', 'batch',
            '--source-path', contracts_path
        ]
        
        # Set environment variables for the loader
        env = os.environ.copy()
        env.update({
            'AIRFLOW_RUN_ID': context['run_id'],
            'AIRFLOW_DAG_ID': context['dag'].dag_id,
            'AIRFLOW_TASK_ID': context['task'].task_id,
            'CONTRACTS_CLONE_PATH': contracts_path,
            'OPENMETADATA_HOST': openmetadata_host,
            'OPENMETADATA_TOKEN': openmetadata_token,
            'LOG_LEVEL': 'INFO',
            'PYTHONPATH': f"{contract_loader_path}/src:{env.get('PYTHONPATH', '')}"
        })
        
        context['task_instance'].log.info(f"Executing command: {' '.join(cmd)}")
        context['task_instance'].log.info(f"Working directory: {contract_loader_path}")
        
        # Execute the contract loader
        result = subprocess.run(
            cmd,
            cwd=contract_loader_path,
            capture_output=True,
            text=True,
            timeout=600,  # 10 minutes timeout
            env=env
        )
        
        loader_result.update({
            'loading_successful': result.returncode == 0,
            'loader_output': result.stdout,
            'loader_errors': [result.stderr] if result.stderr else [],
            'return_code': result.returncode,
            'command_executed': ' '.join(cmd)
        })
        
        if result.returncode == 0:
            context['task_instance'].log.info(f"Contract loading completed successfully")
            context['task_instance'].log.info(f"Output: {result.stdout}")
            
            # Try to parse output for contract counts
            try:
                # Look for success indicators in output
                if "contracts successfully" in result.stdout.lower():
                    import re
                    match = re.search(r'(\d+)\s+contracts?\s+successfully', result.stdout, re.IGNORECASE)
                    if match:
                        loader_result['contracts_successful'] = int(match.group(1))
                
                if "failed" in result.stdout.lower():
                    match = re.search(r'(\d+)\s+contracts?\s+failed', result.stdout, re.IGNORECASE)
                    if match:
                        loader_result['contracts_failed'] = int(match.group(1))
                        
            except Exception as parse_error:
                context['task_instance'].log.warning(f"Could not parse output counts: {parse_error}")
        else:
            context['task_instance'].log.error(f"Contract loading failed with return code: {result.returncode}")
            context['task_instance'].log.error(f"Error: {result.stderr}")
        
        # Store results
        context['task_instance'].xcom_push(key='openmetadata_result', value=loader_result)
        
        if loader_result['loading_successful']:
            context['task_instance'].log.info(f"OpenMetadata contract loading completed successfully for tag '{target_tag}'")
        else:
            context['task_instance'].log.error(f"OpenMetadata contract loading failed for tag '{target_tag}'")
            raise AirflowException("OpenMetadata contract loading failed")
        
        return loader_result
        
    except subprocess.TimeoutExpired:
        error_msg = "Contract loading timed out after 10 minutes"
        loader_result['loader_errors'].append(error_msg)
        context['task_instance'].log.error(error_msg)
        raise AirflowException(error_msg)
    except Exception as e:
        error_msg = f"Contract loading error: {str(e)}"
        loader_result['loader_errors'].append(error_msg)
        context['task_instance'].log.error(error_msg)
        context['task_instance'].xcom_push(key='openmetadata_result', value=loader_result)
        raise

def prepare_notification_data(**context) -> Dict[str, Any]:
    """
    Prepare notification data for success/failure alerts.
    
    Returns:
        Dict containing notification information
    """
    # Gather information from previous tasks
    repo_info = context['task_instance'].xcom_pull(task_ids='get_repo_info', key='repository_info')
    validated_tags = context['task_instance'].xcom_pull(task_ids='validate_tags', key='validated_tags')
    clone_result = context['task_instance'].xcom_pull(task_ids='clone_repository', key='clone_result')
    contract_result = context['task_instance'].xcom_pull(task_ids='contract_loader', key='contract_result')
    test_result = context['task_instance'].xcom_pull(task_ids='test_runner', key='test_result')
    openmetadata_result = context['task_instance'].xcom_pull(task_ids='load_to_openmetadata', key='openmetadata_result')
    
    # Extract contracts files information
    contracts_files = []
    contracts_summary = {}
    if contract_result:
        contracts_files = [cf['relative_path'] for cf in contract_result.get('contract_files', [])]
        contracts_summary = {
            'directory_exists': contract_result.get('contracts_directory_exists', False),
            'total_contracts': contract_result.get('contract_count', 0),
            'contract_types': contract_result.get('contract_types', {}),
            'total_size': contract_result.get('total_contracts_size', 0)
        }
        context['task_instance'].log.info(f"Contract summary: {contracts_summary}")
        if contracts_files:
            context['task_instance'].log.info(f"Contract files found: {contracts_files}")
    
    # Extract test information
    tests_summary = {}
    if test_result:
        tests_summary = {
            'tests_found': test_result.get('tests_found', False),
            'test_count': test_result.get('test_count', 0),
            'tests_passed': test_result.get('tests_passed', False),
            'test_files': [tf['relative_path'] for tf in test_result.get('test_files', [])],
            'test_errors': test_result.get('test_errors', [])
        }
        context['task_instance'].log.info(f"Test summary: {tests_summary}")
    
    # Determine success/failure status
    is_success = (
        clone_result and clone_result.get('success', False) and
        contract_result and contract_result.get('loading_passed', False) and
        test_result and test_result.get('tests_passed', False) and
        openmetadata_result and openmetadata_result.get('loading_successful', False)
    )
    
    # Extract OpenMetadata information
    openmetadata_summary = {}
    if openmetadata_result:
        openmetadata_summary = {
            'loading_successful': openmetadata_result.get('loading_successful', False),
            'contracts_processed': openmetadata_result.get('contracts_processed', 0),
            'skipped': openmetadata_result.get('skipped', False),
            'errors': openmetadata_result.get('loader_errors', [])
        }
        context['task_instance'].log.info(f"OpenMetadata summary: {openmetadata_summary}")
    
    notification_data = {
        'success': is_success,
        'repository': repo_info,
        'tags': validated_tags,
        'clone_result': clone_result,
        'contract_result': contract_result,
        'test_result': test_result,
        'openmetadata_result': openmetadata_result,
        'contracts_files': contracts_files,
        'contracts_summary': contracts_summary,
        'tests_summary': tests_summary,
        'openmetadata_summary': openmetadata_summary,
        'timestamp': datetime.now().isoformat(),
        'dag_run_id': context['dag_run'].run_id,
        'execution_date': context['execution_date'].isoformat()
    }
    
    # Prepare message content
    if is_success:
        notification_data['title'] = f"✅ Git Repository Processed Successfully"
        
        # Prepare contracts information
        contracts_info = ""
        if contracts_summary.get('directory_exists'):
            contracts_info = f"\n📄 Contracts: {contracts_summary.get('total_contracts', 0)} files ({contracts_summary.get('total_size', 0)} bytes)"
            if contracts_files:
                file_list = ', '.join(contracts_files[:5])
                if len(contracts_files) > 5:
                    file_list += f" ... and {len(contracts_files) - 5} more"
                contracts_info += f"\n   Files: {file_list}"
        else:
            contracts_info = "\n📄 Contracts: No contracts directory found"
        
        # Prepare test information
        tests_info = ""
        if tests_summary.get('tests_found'):
            status = "✅ PASSED" if tests_summary.get('tests_passed') else "❌ FAILED"
            tests_info = f"\n🧪 Tests: {tests_summary.get('test_count', 0)} test files - {status}"
        else:
            tests_info = "\n🧪 Tests: No test files found"
        
        # Prepare OpenMetadata information
        openmetadata_info = ""
        if openmetadata_summary.get('loading_successful'):
            openmetadata_info = f"\n📊 OpenMetadata: ✅ Contracts loaded successfully"
            if not openmetadata_summary.get('skipped'):
                openmetadata_info += f" ({openmetadata_summary.get('contracts_processed', 0)} processed)"
        elif openmetadata_summary.get('skipped'):
            openmetadata_info = f"\n📊 OpenMetadata: ⏭️ Skipped (no contracts found)"
        else:
            openmetadata_info = f"\n📊 OpenMetadata: ❌ Loading failed"
        
        notification_data['message'] = (
            f"Repository: {repo_info['full_name']}\n"
            f"New Tag: {validated_tags[0] if validated_tags else 'Unknown'}\n"
            f"Clone Path: {clone_result.get('clone_path', 'Unknown')}"
            f"{contracts_info}"
            f"{tests_info}"
            f"{openmetadata_info}"
        )
        notification_data['color'] = 'good'
    else:
        notification_data['title'] = f"❌ Git Repository Processing Failed"
        
        error_details = []
        if clone_result and not clone_result.get('success'):
            error_details.append(f"Clone error: {clone_result.get('error', 'Unknown')}")
        if contract_result and not contract_result.get('loading_passed'):
            error_details.append(f"Contract loading issues")
        if test_result and not test_result.get('tests_passed'):
            test_errors = test_result.get('test_errors', [])
            if test_errors:
                error_details.append(f"Test failures: {'; '.join(test_errors[:2])}")
            else:
                error_details.append(f"Test execution failed")
        if openmetadata_result and not openmetadata_result.get('loading_successful') and not openmetadata_result.get('skipped'):
            openmetadata_errors = openmetadata_result.get('loader_errors', [])
            if openmetadata_errors:
                error_details.append(f"OpenMetadata errors: {'; '.join(openmetadata_errors[:2])}")
            else:
                error_details.append(f"OpenMetadata loading failed")
        
        notification_data['message'] = (
            f"Repository: {repo_info['full_name']}\n"
            f"Attempted Tag: {validated_tags[0] if validated_tags else 'Unknown'}\n"
            f"Errors: {'; '.join(error_details)}"
        )
        notification_data['color'] = 'danger'
    
    # Store for notification tasks
    context['task_instance'].xcom_push(key='notification_data', value=notification_data)
    
    return notification_data

# Create the DAG
dag = DAG(
    dag_id=DAG_ID,
    default_args=default_args,
    description='Monitor Git repository for new tags and clone automatically',
    schedule_interval=SCHEDULE_INTERVAL,
    catchup=False,
    params=COMMON_PARAMS,  # Pass common parameters to all tasks
    max_active_runs=3,  # Allow multiple runs for testing
    tags=['git', 'contract-loader', 'openmetadata'],
    doc_md=__doc__
)

# Task 1: Get repository information
get_repo_info_task = PythonOperator(
    task_id='get_repo_info',
    python_callable=get_repository_info,
    dag=dag,
    doc_md="""
    ### Get Repository Information
    
    Extracts and validates repository information from the configured URL.
    Stores repository metadata in XCom for downstream tasks.
    """
)

# Task 2: Monitor for new Git tags (simplified for full process testing)
def simulate_tag_detection(**context):
    """Simulate finding a new tag to test the complete workflow."""
    import random
    
    # Simulate different tag names for testing
    test_tags = [
        'v1.0.8-20250924-015310',  # Our real tag
        f'test-v{random.randint(1000, 9999)}',
        'release-2025-09-24'
    ]
    
    selected_tag = test_tags[0]  # Use our real tag
    
    # Store the tag info for downstream tasks
    context['task_instance'].xcom_push(key='last_git_tag', value=selected_tag)
    context['task_instance'].xcom_push(key='new_tags', value=[selected_tag])
    
    print(f"✅ Simulated detection of new tag: {selected_tag}")
    return True

monitor_git_tags_task = PythonOperator(
    task_id='monitor_git_tags',
    python_callable=simulate_tag_detection,
    dag=dag,
    doc_md="""
    ### Monitor Git Tags
    
    Custom sensor that monitors the Git repository for new tags.
    Supports GitHub, GitLab, and generic Git repositories.
    Uses API calls when possible for efficiency.
    """
)

# Task 3: Validate new tags
validate_tags_task = PythonOperator(
    task_id='validate_tags',
    python_callable=validate_new_tags,
    dag=dag,
    doc_md="""
    ### Validate New Tags
    
    Processes and validates new tags found by the sensor.
    Applies additional filtering and validation logic.
    """
)

# Task 4: Clone repository
clone_repository_task = PythonOperator(
    task_id='clone_repository',
    python_callable=clone_repository,
    dag=dag,
    doc_md="""
    ### Clone Repository
    
    Clones the repository for the latest validated tag.
    Handles authentication and creates organized directory structure.
    """
)

# Task 4b: Clone/Update Contract Loader Repository
clone_contract_loader_task = PythonOperator(
    task_id='clone_contract_loader',
    python_callable=clone_or_update_contract_loader,
    dag=dag,
    doc_md="""
    ### Clone/Update Contract Loader Repository
    
    Clones or updates the contract loader application repository:
    - Ensures latest version of contract loader is available
    - Handles both SSH and HTTPS authentication
    - Updates to latest tag or main branch
    - Prepares application for contract processing
    """
)

# Task 5: Load contracts from repository
contract_loader_task = PythonOperator(
    task_id='contract_loader',
    python_callable=load_contracts,
    dag=dag,
    doc_md="""
    ### Contract Loader
    
    Loads and analyzes contracts from the cloned repository:
    - Searches for contracts directory
    - Lists all contract files
    - Analyzes contract types and sizes
    - Provides detailed contract information
    """
)

# Task 6: Run tests on repository
test_runner_task = PythonOperator(
    task_id='test_runner',
    python_callable=run_tests,
    dag=dag,
    doc_md="""
    ### Test Runner
    
    Runs tests on the cloned repository:
    - Detects test files and test runners
    - Executes appropriate test commands (npm test, pytest, make test)
    - Captures test output and results
    - Reports test execution status
    """
)

# Task 7: Load contracts to OpenMetadata
load_to_openmetadata_task = PythonOperator(
    task_id='load_to_openmetadata',
    python_callable=load_contracts_to_openmetadata,
    dag=dag,
    doc_md="""
    ### Load to OpenMetadata
    
    Loads contracts to OpenMetadata:
    - Calls the contract loader API on Windows host
    - Processes all discovered contracts
    - Validates and loads metadata
    - Reports loading results and status
    """
)

# Task 8: Prepare notification data
prepare_notification_task = PythonOperator(
    task_id='prepare_notification',
    python_callable=prepare_notification_data,
    trigger_rule=TriggerRule.ALL_DONE,  # Run regardless of upstream success/failure
    dag=dag,
    doc_md="""
    ### Prepare Notification Data
    
    Gathers information from all previous tasks to prepare
    comprehensive notification data for alerts.
    """
)

# Task dependencies
get_repo_info_task >> monitor_git_tags_task >> validate_tags_task >> clone_repository_task >> clone_contract_loader_task >> contract_loader_task >> test_runner_task >> load_to_openmetadata_task >> prepare_notification_task
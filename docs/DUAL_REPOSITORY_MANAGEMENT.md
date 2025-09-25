# Dual Repository Management

## Overview

The enhanced DAG now supports **dual repository management**, automatically handling both:

1. **Contract Repository** - Contains the data contracts to be processed
2. **Contract Loader Repository** - Contains the contract loader application code

This ensures you always have the latest version of both the contracts and the contract processing application.

## Architecture Flow

```mermaid
flowchart TD
    A[Git Tag Sensor] --> B[Validate Tags]
    B --> C[Clone Contract Repository]
    C --> D[Clone/Update Contract Loader Repository]
    D --> E[Scan Contract Domains]
    E --> F[Run Contract Loader Application]
    F --> G[Load to OpenMetadata]
```

## New Configuration Variables

### Contract Loader Repository
- `contract_loader_repo_url` - Git URL for contract loader repository (default: `git@github.com:your-org/openmetadata-data-contract-loader.git`)
- `contract_loader_clone_path` - Base path for cloning contract loader (default: `/opt/airflow/repos`)
- `contract_loader_access_token` - Access token for contract loader repo (optional, can reuse `git_access_token`)
- `contract_loader_tag_pattern` - Pattern to filter contract loader tags (optional)

### Repository Paths
- **Contract Repository**: `{git_clone_path}/{repo_name}` 
- **Contract Loader Repository**: `{contract_loader_clone_path}/openmetadata-data-contract-loader`

## New Task: `clone_contract_loader`

### Purpose
Ensures the contract loader application is always up-to-date by:
- Cloning the contract loader repository if it doesn't exist
- Updating to the latest tag/version if it already exists
- Using the same authentication methods as the contract repository

### Task Dependencies
```
clone_repository → clone_contract_loader → contract_loader
```

## Key Features

### 1. Automatic Version Management
- **First Run**: Clones both repositories
- **Subsequent Runs**: Updates contract repository with new tags, updates contract loader to latest version

### 2. Authentication Support
- **SSH**: Uses `/opt/airflow/.ssh/id_rsa` for both repositories
- **HTTPS**: Uses access tokens for both repositories
- **Mixed**: Can use different authentication methods for each repository

### 3. Version Synchronization
- Contract repository follows tag-based triggers
- Contract loader repository uses latest tags or main/master branch
- Both repositories updated on each DAG run

### 4. Path Management
- Contract repository cloned per tag: `{git_clone_path}/{tag_name}`
- Contract loader repository updated in place: `{contract_loader_clone_path}/repo_name`

## Configuration Example

```python
# Airflow Variables
git_repo_url = "git@github.com:company/contracts.git"
git_clone_path = "/opt/airflow/cloned_repos"

# NEW: Contract Loader Repository
contract_loader_repo_url = "git@github.com:company/openmetadata-data-contract-loader.git"
contract_loader_clone_path = "/opt/airflow/repos"
```

## Benefits

### 1. Always Latest Code
- Contract processing logic is always current
- No manual updates needed for contract loader application

### 2. Synchronized Deployments
- Contract changes trigger updates to both repositories
- Ensures compatibility between contracts and processing logic

### 3. Environment Consistency
- Same authentication and clone strategies for both repositories
- Consistent directory structures and permissions

### 4. Rollback Capability
- Contract repository maintains tag history
- Contract loader repository maintains version history

## Monitoring

The DAG provides detailed logging for both repositories:

```
INFO - Cloning contract loader repository git@github.com:company/loader.git to /opt/airflow/repos/loader
INFO - Updated contract loader to tag: v2.1.0
INFO - Using contract loader at: /opt/airflow/repos/openmetadata-data-contract-loader
```

## Validation

Run the quick validation check:
```bash
python quick_check.py
```

Expected output:
```
🎉 ALL 2 CHECKS PASSED!
✅ Dual repository management is ready
```

## Workflow Summary

1. **Tag Detection** - Monitor contract repository for new tags
2. **Contract Repository** - Clone specific tag version
3. **Contract Loader Repository** - Clone/update to latest version
4. **Domain Scanning** - Scan contracts using updated application
5. **Processing** - Run contract loader with latest code
6. **OpenMetadata** - Load contracts using updated application

This architecture ensures both your contracts and your contract processing application are always in sync and up-to-date.
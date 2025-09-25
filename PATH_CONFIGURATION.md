# Airflow Git Contract Loader - Path Configuration Summary

## Path Relationships Explanation

### 📁 **git_clone_path** (Contract repository base)
- **Purpose**: Where contract repositories are cloned
- **Example**: `/opt/airflow/cloned_repos`
- **Contains**: Multiple repository clones (one per tag)
- **Structure**: `{git_clone_path}/{tag_name}/`

### 🔧 **contract_loader_path** (Application installation - LEGACY)  
- **Purpose**: Static path for contract loader application (deprecated in dual repo mode)
- **Example**: `/opt/airflow/repos/openmetadata-data-contract-loader`
- **Note**: Replaced by dynamic cloning in dual repository mode

### 📦 **contract_loader_clone_path** (Contract loader repository base - NEW)
- **Purpose**: Where contract loader repository is cloned/updated
- **Example**: `/opt/airflow/repos`
- **Contains**: Latest contract loader application code
- **Structure**: `{contract_loader_clone_path}/openmetadata-data-contract-loader/`

### 📂 **Domain/Subdomain Structure**
- **scan_root_domains**: Enable domain scanning (true/false, default: 'true')
- **contracts_subdir**: Optional subdirectory filter (default: '' = scan root)
- **Structure**: Root folders = domains, subfolders = subdomains

## Dual Repository Architecture

### Contract Repository (Tag-based)
```
{git_clone_path}/
├── v1.0.0/                      # Tag-specific clone
│   ├── domain1/
│   │   └── contracts...
├── v1.0.1/                      # Another tag clone
│   ├── domain1/
│   │   └── contracts...
```

### Contract Loader Repository (Version-managed)
```
{contract_loader_clone_path}/
└── openmetadata-data-contract-loader/    # Always latest version
    ├── src/
    ├── main.py
    └── requirements.txt
```

## Repository Structure Expected

```
contract-repo/                    # Cloned repository
├── domain1/                      # Domain folder (root level)
│   ├── subdomain1/              # Subdomain folder
│   │   ├── contract1.yml        # Contract files
│   │   └── contract2.yml
│   ├── subdomain2/
│   │   └── contract3.yml
│   └── direct_contract.yml      # Can be directly in domain
├── domain2/                     # Another domain
│   ├── subdomain3/
│   │   └── contract4.yml
│   └── contract5.yml           # Direct in domain
└── domain3/
    └── contract6.yml
```

## Flow Example

```
1. Repository Clone:
   git_clone_path + "/" + repo_name
   /opt/airflow/cloned_repos/my-contracts-repo

2. Domain Scanning:
   scan_path = {git_clone_path}/{repo_name}/{contracts_subdir} OR {git_clone_path}/{repo_name}
   /opt/airflow/cloned_repos/my-contracts-repo/

3. Domain Structure Discovery:
   - domain1/subdomain1/ -> contracts found
   - domain1/subdomain2/ -> contracts found  
   - domain2/ -> direct contracts found
   - etc.

4. Contract Loader Execution:
   {contract_loader_path}/main.py processes each domain/subdomain
   /opt/airflow/repos/openmetadata-data-contract-loader/main.py
```

## Required Airflow Variables

| Variable | Purpose | Example |
|----------|---------|---------|
| `git_clone_path` | Base path for contract repo clones | `/opt/airflow/cloned_repos` |
| `contract_loader_path` | Contract loader app installation | `/opt/airflow/repos/openmetadata-data-contract-loader` |
| `contract_loader_venv` | Contract loader Python environment | `/opt/airflow/venvs/contract-loader/bin/python` |
| `scan_root_domains` | Enable domain/subdomain scanning | `true` |
| `contracts_subdir` | Optional subdirectory filter | `''` (empty = scan root) |

## ✅ Updated Configuration

The current DAG is now configured to:

1. ✅ Clone contract repository to `{git_clone_path}/{repo_name}`
2. ✅ Scan for domain folders at root or subdirectory level
3. ✅ Map domains → subdomains → contract files
4. ✅ Process each domain/subdomain structure
5. ✅ Execute contract loader with domain-aware processing
6. ✅ Use parameterized paths from Airflow Variables

## Integration Status: READY FOR DOMAIN SCANNING ✅

The contract loader now supports hierarchical domain/subdomain structure scanning, providing better organization and metadata for contract processing.
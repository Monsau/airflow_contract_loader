# Git Repository Tag Monitor with Apache Airflow

A comprehensive Docker-based Apache Airflow project that automatically monitors Git repositories for new tags and clones them when detected. This solution supports GitHub, GitLab, and generic Git repositories with advanced features like authentication, notifications, and validation.

## 🚀 Features

- **Automatic Tag Monitoring**: Continuously monitors Git repositories for new tags
- **Multi-Platform Support**: Works with GitHub, GitLab, and any Git repository
- **Smart Cloning**: Automatically clones repositories when new tags are detected
- **Comprehensive Validation**: Validates cloned repositories for integrity
- **Flexible Authentication**: Supports token-based authentication and SSH keys
- **Rich Notifications**: Slack and email notifications for success/failure events
- **Error Handling**: Robust error handling with retries and detailed logging
- **Configurable**: Highly configurable via Airflow Variables and environment settings
- **Docker-First**: Complete Docker Compose setup for easy deployment
- **Production Ready**: Includes monitoring, logging, and scalability features

## 📋 Table of Contents

- [Prerequisites](#prerequisites)
- [Quick Start](#quick-start)
- [Configuration](#configuration)
- [Architecture](#architecture)
- [DAG Explanation](#dag-explanation)
- [Troubleshooting](#troubleshooting)
- [Advanced Configuration](#advanced-configuration)
- [Contributing](#contributing)

## 🔧 Prerequisites

- Docker and Docker Compose
- Git (for local development)
- Access to the Git repository you want to monitor
- (Optional) GitHub/GitLab API tokens for private repositories
- (Optional) Slack webhook URL for notifications

### System Requirements

- **Memory**: Minimum 4GB RAM (8GB recommended)
- **CPU**: Minimum 2 cores (4 cores recommended)
- **Disk**: Minimum 10GB free space
- **Network**: Internet access for Git operations and API calls

## 🚀 Quick Start

### 1. Clone the Project

```bash
git clone <this-repository-url>
cd airflow_git
```

### 2. Initial Setup

```bash
# Make setup script executable (Linux/Mac)
chmod +x scripts/setup.sh

# Run setup script
./scripts/setup.sh
```

For Windows (PowerShell):
```powershell
# Create .env file from example
Copy-Item .env.example .env

# Create necessary directories
New-Item -ItemType Directory -Force -Path logs, dags, plugins, cloned_repos, scripts, config
```

### 3. Configure Environment

Edit the `.env` file with your specific configuration:

```bash
# Required: Repository to monitor
GIT_REPO_URL=https://github.com/your-username/your-repo.git
GIT_REPO_NAME=your-repo

# Required: Git credentials
GIT_USERNAME=your-git-username
GIT_EMAIL=your-email@example.com

# Optional: API tokens for private repositories
GITHUB_TOKEN=your-github-token
GITLAB_TOKEN=your-gitlab-token

# Optional: Notifications
SLACK_WEBHOOK_URL=your-slack-webhook-url
EMAIL_SMTP_SERVER=smtp.gmail.com
EMAIL_USERNAME=your-email@gmail.com
EMAIL_PASSWORD=your-app-password
```

### 4. Start the Services

```bash
# Start all services
docker-compose up -d

# Check service status
docker-compose ps

# View logs
docker-compose logs -f
```

### 5. Access Airflow UI

1. Open your browser and go to http://localhost:8080
2. Login with default credentials:
   - **Username**: `airflow`
   - **Password**: `airflow`
3. Navigate to the `git_tag_monitor_and_clone` DAG
4. Configure Airflow Variables (see [Configuration](#configuration) section)

### 6. Configure Airflow Variables

In the Airflow UI, go to **Admin** > **Variables** and set:

| Variable | Value | Description |
|----------|-------|-------------|
| `git_repo_url` | `https://github.com/owner/repo.git` | Repository URL to monitor |
| `git_repo_type` | `github` or `gitlab` or `git` | Repository platform type |
| `git_clone_path` | `/opt/airflow/cloned_repos` | Base path for clones |
| `git_access_token` | `your-token` | API access token (optional) |
| `git_notification_slack_webhook` | `webhook-url` | Slack webhook (optional) |
| `git_notification_email` | `email@example.com` | Notification email (optional) |

## ⚙️ Configuration

### Environment Variables

The project uses several environment variables for configuration:

#### Core Configuration
- `AIRFLOW_UID`: User ID for Airflow (Linux/Mac only)
- `GIT_REPO_URL`: URL of the repository to monitor
- `GIT_REPO_NAME`: Name of the repository
- `GIT_USERNAME`: Git username for commits
- `GIT_EMAIL`: Git email for commits

#### Authentication
- `GITHUB_TOKEN`: GitHub personal access token
- `GITLAB_TOKEN`: GitLab access token
- `GITLAB_URL`: GitLab instance URL (default: https://gitlab.com)
- `SSH_KEY_PATH`: Path to SSH private key

#### Notifications
- `SLACK_WEBHOOK_URL`: Slack incoming webhook URL
- `EMAIL_SMTP_SERVER`: SMTP server for email notifications
- `EMAIL_SMTP_PORT`: SMTP port (default: 587)
- `EMAIL_USERNAME`: SMTP username
- `EMAIL_PASSWORD`: SMTP password

#### Clone Settings
- `CLONE_DEPTH`: Git clone depth (default: 1)
- `CLONE_SINGLE_BRANCH`: Clone single branch only (default: true)

### Airflow Variables

Configure these in the Airflow UI under Admin > Variables:

| Variable | Type | Default | Description |
|----------|------|---------|-------------|
| `git_repo_url` | String | Required | Repository URL to monitor |
| `git_repo_type` | String | `github` | Repository type (github/gitlab/git) |
| `git_clone_path` | String | `/opt/airflow/cloned_repos` | Base clone directory |
| `git_access_token` | String | None | API access token |
| `git_tag_pattern` | String | None | Regex pattern to filter tags |
| `git_clone_depth` | String | `1` | Clone depth for git operations |
| `git_notification_slack_webhook` | String | None | Slack webhook URL |
| `git_notification_email` | String | None | Email for notifications |

### Repository Authentication

#### GitHub

1. **Public repositories**: No authentication required
2. **Private repositories**: 
   - Create a Personal Access Token in GitHub Settings
   - Add token to `GITHUB_TOKEN` environment variable
   - Or set `git_access_token` Airflow Variable

#### GitLab

1. **Public repositories**: No authentication required
2. **Private repositories**:
   - Create an Access Token in GitLab Settings
   - Add token to `GITLAB_TOKEN` environment variable
   - Set `GITLAB_URL` for self-hosted instances

#### SSH Authentication

1. Generate SSH key pair:
   ```bash
   ssh-keygen -t rsa -b 4096 -f ~/.ssh/airflow_git_key
   ```

2. Add public key to your Git platform (GitHub/GitLab)

3. Mount private key in Docker:
   ```yaml
   volumes:
     - ~/.ssh/airflow_git_key:/opt/airflow/.ssh/id_rsa:ro
   ```

4. Set `SSH_KEY_PATH=/opt/airflow/.ssh/id_rsa`

## 🏗️ Architecture

### System Components

```
┌─────────────────┐    ┌─────────────────┐    ┌─────────────────┐
│   Airflow Web   │    │  Airflow        │    │   Airflow       │
│   Server        │    │  Scheduler      │    │   Worker        │
│   (Port 8080)   │    │                 │    │                 │
└─────────────────┘    └─────────────────┘    └─────────────────┘
         │                       │                       │
         └───────────────────────┼───────────────────────┘
                                 │
┌─────────────────┐    ┌─────────────────┐    ┌─────────────────┐
│   PostgreSQL    │    │     Redis       │    │   Git Tag       │
│   Database      │    │     Broker      │    │   Sensor        │
│                 │    │                 │    │   Plugin        │
└─────────────────┘    └─────────────────┘    └─────────────────┘
```

### Data Flow

1. **Git Tag Sensor** monitors repository for new tags using API calls
2. **Validation Task** processes and filters new tags
3. **Clone Task** clones repository for the latest tag
4. **Validation Task** verifies the cloned repository
5. **Notification Tasks** send alerts via Slack/Email

### Directory Structure

```
airflow_git/
├── docker-compose.yml          # Main compose file
├── Dockerfile                  # Custom Airflow image
├── requirements.txt            # Python dependencies
├── .env.example               # Environment template
├── .env                       # Your configuration (create from example)
├── config/
│   └── airflow.cfg            # Airflow configuration
├── dags/
│   └── git_tag_monitor_dag.py # Main DAG file
├── plugins/
│   └── git_tag_sensor.py      # Custom sensor plugin
├── scripts/
│   └── setup.sh               # Setup script
├── logs/                      # Airflow logs (created at runtime)
├── cloned_repos/              # Cloned repositories (created at runtime)
└── README.md                  # This file
```

## 📊 DAG Explanation

### DAG Overview

The `git_tag_monitor_and_clone` DAG implements a complete workflow for monitoring and cloning Git repositories when new tags are detected.

### Task Breakdown

#### 1. `get_repo_info`
- **Type**: PythonOperator
- **Purpose**: Extracts repository information from the configured URL
- **Outputs**: Repository metadata (owner, name, clone path, etc.)

#### 2. `monitor_git_tags`
- **Type**: GitTagSensor (Custom)
- **Purpose**: Monitors repository for new tags
- **Mode**: API-based monitoring (GitHub/GitLab) or Git-based
- **Poke Interval**: 5 minutes
- **Timeout**: 10 minutes

#### 3. `validate_tags`
- **Type**: PythonOperator
- **Purpose**: Validates and filters new tags
- **Features**: Pattern matching, format validation

#### 4. `clone_repository`
- **Type**: PythonOperator
- **Purpose**: Clones repository for the latest tag
- **Features**: Authentication, depth control, error handling

#### 5. `validate_clone`
- **Type**: PythonOperator
- **Purpose**: Validates the cloned repository
- **Checks**: Path exists, Git repo validity, correct tag, file count

#### 6. `prepare_notification`
- **Type**: PythonOperator
- **Purpose**: Prepares notification data
- **Trigger**: ALL_DONE (runs regardless of upstream status)

#### 7. `send_slack_notification`
- **Type**: PythonOperator
- **Purpose**: Sends Slack notifications
- **Trigger**: ALL_DONE
- **Condition**: Skipped if webhook not configured

#### 8. `send_email_notification`
- **Type**: EmailOperator
- **Purpose**: Sends email notifications
- **Trigger**: ALL_DONE
- **Format**: HTML email with detailed information

### Task Dependencies

```
get_repo_info → monitor_git_tags → validate_tags → clone_repository → validate_clone → prepare_notification
                                                                                              ↓
                                                                       ┌─ send_slack_notification
                                                                       └─ send_email_notification
```

### Error Handling

- **Retries**: All tasks have 3 retries with 5-minute delays
- **Timeouts**: Tasks have appropriate timeouts to prevent hanging
- **Notifications**: Both success and failure notifications are sent
- **Logging**: Comprehensive logging at INFO level
- **XCom**: Extensive use of XCom for data passing between tasks

## 🔍 Troubleshooting

### Common Issues

#### 1. Permission Errors

**Problem**: Permission denied errors when accessing files
**Solution**:
```bash
# Linux/Mac: Set correct AIRFLOW_UID
echo "AIRFLOW_UID=$(id -u)" >> .env

# Restart containers
docker-compose down
docker-compose up -d
```

#### 2. Git Authentication Failures

**Problem**: Authentication errors when accessing private repositories
**Solutions**:
- Verify API tokens are correct and have appropriate permissions
- Check token expiration dates
- Ensure SSH keys are properly configured
- Test authentication outside of Airflow:
  ```bash
  git ls-remote https://token@github.com/owner/repo.git
  ```

#### 3. Sensor Timeout

**Problem**: GitTagSensor times out without finding tags
**Solutions**:
- Check repository URL is correct
- Verify repository has tags
- Increase sensor timeout in DAG configuration
- Check API rate limits

#### 4. Clone Failures

**Problem**: Repository cloning fails
**Solutions**:
- Verify sufficient disk space
- Check network connectivity
- Validate clone path permissions
- Review authentication configuration

#### 5. Missing Dependencies

**Problem**: Import errors for Git libraries
**Solutions**:
```bash
# Rebuild containers with dependencies
docker-compose build --no-cache
docker-compose up -d
```

### Debugging Commands

```bash
# Check container logs
docker-compose logs airflow-scheduler
docker-compose logs airflow-worker

# Access Airflow container
docker-compose exec airflow-webserver bash

# Test Git operations manually
docker-compose exec airflow-worker python -c "import git; print('GitPython works')"

# Check disk space
docker-compose exec airflow-worker df -h

# Verify permissions
docker-compose exec airflow-worker ls -la /opt/airflow/cloned_repos
```

### Performance Monitoring

Monitor the following metrics:

1. **DAG Performance**:
   - Task duration trends
   - Failure rates
   - Resource utilization

2. **Storage Usage**:
   - Cloned repository sizes
   - Available disk space
   - Log file growth

3. **Network Usage**:
   - API call frequency
   - Clone operation bandwidth
   - Rate limit status

## 🔧 Advanced Configuration

### Custom Tag Filtering

Use regex patterns to filter specific tags:

```python
# In Airflow Variables
git_tag_pattern = r"^v\d+\.\d+\.\d+$"  # Only semantic versions
git_tag_pattern = r"^release-.*"       # Only release tags
git_tag_pattern = r"^(?!.*-dev$).*"    # Exclude dev tags
```

### Multiple Repository Monitoring

To monitor multiple repositories, create additional DAG instances:

1. Copy the DAG file with a new name
2. Update the `DAG_ID` and configuration variables
3. Set repository-specific Airflow Variables

### Custom Notification Channels

Extend the notification system by adding custom operators:

```python
# Example: Discord notification
class DiscordNotificationOperator(BaseOperator):
    def execute(self, context):
        # Discord webhook implementation
        pass
```

### Resource Optimization

#### For Large Repositories:
- Increase `CLONE_DEPTH` for shallow clones
- Use `CLONE_SINGLE_BRANCH=true`
- Implement cleanup tasks for old clones

#### For High Frequency Monitoring:
- Adjust sensor `poke_interval`
- Implement caching mechanisms
- Use webhook-based triggering instead of polling

### Security Hardening

1. **Secrets Management**:
   ```bash
   # Use Docker secrets
   echo "your-token" | docker secret create github_token -
   ```

2. **Network Security**:
   ```yaml
   # In docker-compose.yml
   networks:
     airflow_network:
       internal: true
   ```

3. **Access Control**:
   - Configure Airflow RBAC
   - Implement custom authentication backends
   - Use LDAP/OAuth integration

### Monitoring and Alerting

#### Prometheus Integration:
```python
# Add to DAG
from airflow.providers.prometheus.hooks.prometheus import PrometheusHook

def send_metrics(**context):
    prometheus = PrometheusHook()
    prometheus.send_metric("git_clone_success", 1)
```

#### Custom Health Checks:
```bash
# Add health check endpoint
curl http://localhost:8080/health
```

## 🤝 Contributing

### Development Setup

1. **Fork and Clone**:
   ```bash
   git clone https://github.com/your-username/airflow-git-monitor.git
   cd airflow-git-monitor
   ```

2. **Create Development Environment**:
   ```bash
   # Use development docker-compose
   docker-compose -f docker-compose.dev.yml up -d
   ```

3. **Code Style**:
   ```bash
   # Install pre-commit hooks
   pip install pre-commit
   pre-commit install
   
   # Format code
   black dags/ plugins/
   flake8 dags/ plugins/
   ```

### Testing

```bash
# Run unit tests
docker-compose exec airflow-worker python -m pytest tests/

# Test DAG syntax
docker-compose exec airflow-worker python dags/git_tag_monitor_dag.py

# Integration tests
docker-compose exec airflow-worker airflow dags test git_tag_monitor_and_clone
```

### Contribution Guidelines

1. Follow PEP 8 code style
2. Add unit tests for new features
3. Update documentation
4. Create detailed commit messages
5. Submit pull requests to the `develop` branch

## 📄 License

This project is licensed under the Apache License 2.0 - see the [LICENSE](LICENSE) file for details.

## 📞 Support

- **Issues**: Report bugs and feature requests on GitHub Issues
- **Discussions**: Join discussions on GitHub Discussions
- **Documentation**: Check the official Apache Airflow documentation
- **Community**: Join the Apache Airflow Slack community

## 📝 Changelog

### v1.0.0 (2025-09-22)
- Initial release
- Basic Git tag monitoring functionality
- Support for GitHub, GitLab, and generic Git repositories
- Docker Compose setup
- Slack and email notifications
- Comprehensive documentation

---

## 🎯 Next Steps

After setting up the project:

1. **Test the Setup**: 
   - Trigger the DAG manually
   - Verify tag detection works
   - Test clone operations

2. **Configure Monitoring**:
   - Set up proper notification channels
   - Configure alerting rules
   - Monitor resource usage

3. **Customize for Your Needs**:
   - Adjust tag filtering patterns
   - Modify clone destination structure
   - Add custom validation logic

4. **Production Deployment**:
   - Review security settings
   - Set up backup procedures
   - Implement log aggregation

Happy monitoring! 🚀
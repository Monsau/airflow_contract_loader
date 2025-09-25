# Makefile for Airflow Git Project
# Provides convenient commands for common operations

.PHONY: help setup start stop restart status logs clean build test health

# Default target
.DEFAULT_GOAL := help

# Docker Compose command
DOCKER_COMPOSE := $(shell command -v docker-compose 2> /dev/null || echo "docker compose")

# Configuration
DAG_ID := git_tag_monitor_and_clone
BACKUP_DIR := backups

help: ## Show this help message
	@echo "Airflow Git Project - Available Commands"
	@echo "========================================"
	@awk 'BEGIN {FS = ":.*##"; printf "\nUsage:\n  make \033[36m<target>\033[0m\n\nTargets:\n"} /^[a-zA-Z_-]+:.*?##/ { printf "  \033[36m%-15s\033[0m %s\n", $$1, $$2 } /^##@/ { printf "\n\033[1m%s\033[0m\n", substr($$0, 5) }' $(MAKEFILE_LIST)

##@ Setup and Installation

setup: ## Initial project setup
	@echo "🚀 Setting up Airflow Git Project..."
	@if [ ! -f .env ]; then \
		cp .env.example .env; \
		echo "✅ Created .env file from template"; \
	fi
	@mkdir -p logs dags plugins cloned_repos scripts config $(BACKUP_DIR)
	@echo "✅ Created necessary directories"
	@$(DOCKER_COMPOSE) up airflow-init
	@echo "✅ Setup completed!"

build: ## Build Docker images
	@echo "🔨 Building Docker images..."
	@$(DOCKER_COMPOSE) build --no-cache

##@ Service Management

start: ## Start all services
	@echo "🚀 Starting Airflow services..."
	@$(DOCKER_COMPOSE) up -d
	@echo "✅ Services started. Access UI at http://localhost:8080"

stop: ## Stop all services
	@echo "🛑 Stopping Airflow services..."
	@$(DOCKER_COMPOSE) down

restart: ## Restart all services
	@echo "🔄 Restarting Airflow services..."
	@$(DOCKER_COMPOSE) down
	@$(DOCKER_COMPOSE) up -d
	@echo "✅ Services restarted"

status: ## Show service status
	@echo "📊 Service Status:"
	@$(DOCKER_COMPOSE) ps

##@ Monitoring and Logs

logs: ## Show logs for all services
	@$(DOCKER_COMPOSE) logs -f

logs-scheduler: ## Show scheduler logs
	@$(DOCKER_COMPOSE) logs -f airflow-scheduler

logs-webserver: ## Show webserver logs
	@$(DOCKER_COMPOSE) logs -f airflow-webserver

logs-worker: ## Show worker logs
	@$(DOCKER_COMPOSE) logs -f airflow-worker

##@ DAG Management

list-dags: ## List all DAGs
	@$(DOCKER_COMPOSE) exec airflow-webserver airflow dags list

trigger-dag: ## Trigger the main DAG
	@echo "🎯 Triggering DAG: $(DAG_ID)"
	@$(DOCKER_COMPOSE) exec airflow-webserver airflow dags trigger $(DAG_ID)

dag-state: ## Show DAG state
	@$(DOCKER_COMPOSE) exec airflow-webserver airflow dags state $(DAG_ID)

test-dag: ## Test DAG syntax
	@echo "🧪 Testing DAG syntax..."
	@$(DOCKER_COMPOSE) exec airflow-webserver python /opt/airflow/dags/git_tag_monitor_dag.py
	@echo "✅ DAG syntax is valid"

pause-dag: ## Pause the main DAG
	@$(DOCKER_COMPOSE) exec airflow-webserver airflow dags pause $(DAG_ID)
	@echo "⏸️ DAG paused"

unpause-dag: ## Unpause the main DAG
	@$(DOCKER_COMPOSE) exec airflow-webserver airflow dags unpause $(DAG_ID)
	@echo "▶️ DAG unpaused"

##@ Database and Backup

backup-db: ## Backup Airflow database
	@echo "💾 Creating database backup..."
	@mkdir -p $(BACKUP_DIR)
	@$(DOCKER_COMPOSE) exec postgres pg_dump -U airflow airflow > $(BACKUP_DIR)/airflow_backup_$(shell date +%Y%m%d_%H%M%S).sql
	@echo "✅ Database backup created in $(BACKUP_DIR)/"

restore-db: ## Restore database from backup (requires BACKUP_FILE variable)
	@if [ -z "$(BACKUP_FILE)" ]; then \
		echo "❌ Please specify BACKUP_FILE=path/to/backup.sql"; \
		exit 1; \
	fi
	@echo "🔄 Restoring database from $(BACKUP_FILE)..."
	@$(DOCKER_COMPOSE) exec -T postgres psql -U airflow -d airflow < $(BACKUP_FILE)
	@echo "✅ Database restored"

reset-db: ## Reset Airflow database (WARNING: This will delete all data)
	@echo "⚠️ This will delete all Airflow data. Are you sure? [y/N]" && read ans && [ $${ans:-N} = y ]
	@$(DOCKER_COMPOSE) down
	@docker volume rm airflow_git_postgres-db-volume 2>/dev/null || true
	@$(DOCKER_COMPOSE) up airflow-init
	@echo "✅ Database reset completed"

##@ Maintenance and Cleanup

clean-logs: ## Clean old log files (older than 7 days)
	@echo "🧹 Cleaning old log files..."
	@find logs/ -name "*.log" -mtime +7 -delete 2>/dev/null || true
	@echo "✅ Log cleanup completed"

clean-repos: ## Clean old cloned repositories (older than 30 days)
	@echo "🧹 Cleaning old cloned repositories..."
	@find cloned_repos/ -type d -mtime +30 -exec rm -rf {} + 2>/dev/null || true
	@echo "✅ Repository cleanup completed"

clean-dag-runs: ## Clean old DAG runs (older than 7 days)
	@echo "🧹 Cleaning old DAG runs..."
	@$(DOCKER_COMPOSE) exec airflow-webserver airflow db clean --days 7 --dag-id $(DAG_ID) --yes
	@echo "✅ DAG runs cleanup completed"

clean-all: clean-logs clean-repos clean-dag-runs ## Run all cleanup tasks
	@echo "✅ All cleanup tasks completed"

##@ Development and Testing

shell: ## Open shell in Airflow webserver container
	@$(DOCKER_COMPOSE) exec airflow-webserver bash

shell-worker: ## Open shell in Airflow worker container
	@$(DOCKER_COMPOSE) exec airflow-worker bash

shell-db: ## Open PostgreSQL shell
	@$(DOCKER_COMPOSE) exec postgres psql -U airflow -d airflow

test-git: ## Test Git connectivity
	@echo "🧪 Testing Git connectivity..."
	@$(DOCKER_COMPOSE) exec airflow-worker git --version
	@$(DOCKER_COMPOSE) exec airflow-worker python -c "import git; print('GitPython version:', git.__version__)"
	@echo "✅ Git connectivity test passed"

test-python: ## Test Python dependencies
	@echo "🧪 Testing Python dependencies..."
	@$(DOCKER_COMPOSE) exec airflow-worker python -c "import github; print('PyGithub available')"
	@$(DOCKER_COMPOSE) exec airflow-worker python -c "import gitlab; print('python-gitlab available')"
	@$(DOCKER_COMPOSE) exec airflow-worker python -c "import requests; print('requests available')"
	@echo "✅ Python dependencies test passed"

##@ Health and Monitoring

health: ## Perform comprehensive health check
	@echo "🏥 Performing health check..."
	@echo "Docker status:"
	@docker info >/dev/null && echo "  ✅ Docker is running" || echo "  ❌ Docker is not running"
	@echo "Service status:"
	@$(DOCKER_COMPOSE) ps
	@echo "Disk usage:"
	@du -sh logs/ cloned_repos/ . 2>/dev/null || echo "  Directories not found"
	@echo "Web UI status:"
	@curl -s http://localhost:8080/health >/dev/null && echo "  ✅ Web UI is accessible" || echo "  ❌ Web UI is not accessible"

monitor: ## Show resource usage
	@echo "📊 Resource Usage:"
	@$(DOCKER_COMPOSE) exec airflow-webserver df -h
	@echo ""
	@$(DOCKER_COMPOSE) exec airflow-webserver free -h
	@echo ""
	@echo "Container stats:"
	@docker stats --no-stream --format "table {{.Container}}\t{{.CPUPerc}}\t{{.MemUsage}}"

##@ Configuration

show-config: ## Show current configuration
	@echo "📋 Current Configuration:"
	@echo "Environment file:"
	@cat .env 2>/dev/null || echo "  .env file not found"
	@echo ""
	@echo "Docker Compose services:"
	@$(DOCKER_COMPOSE) config --services

validate-config: ## Validate Docker Compose configuration
	@echo "✅ Validating Docker Compose configuration..."
	@$(DOCKER_COMPOSE) config >/dev/null
	@echo "✅ Configuration is valid"

##@ Quick Actions

quick-start: setup start ## Quick start: setup and start services
	@echo "🎉 Quick start completed!"
	@echo "📱 Access Airflow UI: http://localhost:8080"
	@echo "👤 Default credentials: airflow/airflow"

full-restart: stop clean-logs start ## Full restart with log cleanup
	@echo "🔄 Full restart completed"

dev-mode: ## Start in development mode with volume mounts
	@echo "🔧 Starting in development mode..."
	@$(DOCKER_COMPOSE) -f docker-compose.yml -f docker-compose.dev.yml up -d

##@ Documentation

docs: ## Generate documentation
	@echo "📚 Documentation available in README.md"
	@echo "🌐 Airflow docs: https://airflow.apache.org/docs/"

##@ Troubleshooting

troubleshoot: ## Run troubleshooting checks
	@echo "🔍 Running troubleshooting checks..."
	@echo "1. Checking Docker status..."
	@docker info >/dev/null || (echo "❌ Docker not running" && exit 1)
	@echo "2. Checking service status..."
	@$(DOCKER_COMPOSE) ps
	@echo "3. Checking logs for errors..."
	@$(DOCKER_COMPOSE) logs --tail=20 | grep -i error || echo "No recent errors found"
	@echo "4. Checking disk space..."
	@df -h . | tail -1
	@echo "✅ Troubleshooting checks completed"

fix-permissions: ## Fix file permissions (Linux/Mac only)
	@echo "🔧 Fixing file permissions..."
	@sudo chown -R $(shell id -u):$(shell id -g) logs dags plugins cloned_repos config
	@echo "✅ Permissions fixed"
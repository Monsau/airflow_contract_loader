"""
Git Tag Sensor Plugin for Apache Airflow

This plugin provides a custom sensor to monitor Git repositories for new tags.
It supports both GitHub and GitLab repositories with API-based monitoring.
"""

import os
import logging
from datetime import datetime, timedelta
from typing import Any, Dict, List, Optional, Union

from airflow.sensors.base import BaseSensorOperator
from airflow.utils.context import Context
from airflow.utils.decorators import apply_defaults
from airflow.exceptions import AirflowException

try:
    import git
    from git import Repo
    HAS_GITPYTHON = True
except ImportError:
    HAS_GITPYTHON = False

try:
    from github import Github
    HAS_GITHUB = True
except ImportError:
    HAS_GITHUB = False

try:
    import gitlab
    HAS_GITLAB = True
except ImportError:
    HAS_GITLAB = False

import requests


class GitTagSensor(BaseSensorOperator):
    """
    Sensor that monitors a Git repository for new tags.
    
    This sensor can work in two modes:
    1. API mode: Uses GitHub/GitLab API to check for new tags (recommended)
    2. Git mode: Clones/fetches repository and checks tags locally
    
    :param repo_url: URL of the Git repository to monitor
    :param repo_type: Type of repository ('github', 'gitlab', or 'git')
    :param access_token: Access token for API authentication (required for private repos)
    :param last_tag_xcom_key: XCom key to store the last seen tag
    :param tag_pattern: Optional regex pattern to filter tags
    :param branch: Branch to monitor for tags (default: main)
    :param clone_path: Local path for git operations (only for git mode)
    :param gitlab_url: GitLab instance URL (for self-hosted GitLab)
    """
    
    template_fields = ['repo_url', 'access_token', 'tag_pattern']
    
    @apply_defaults
    def __init__(
        self,
        repo_url: str,
        repo_type: str = 'github',
        access_token: Optional[str] = None,
        last_tag_xcom_key: str = 'last_git_tag',
        tag_pattern: Optional[str] = None,
        branch: str = 'main',
        clone_path: Optional[str] = None,
        gitlab_url: str = 'https://gitlab.com',
        ssh_key_path: Optional[str] = None,
        **kwargs
    ):
        super().__init__(**kwargs)
        
        self.repo_url = repo_url
        self.repo_type = repo_type.lower()
        self.access_token = access_token
        self.last_tag_xcom_key = last_tag_xcom_key
        self.tag_pattern = tag_pattern
        self.branch = branch
        self.clone_path = clone_path or '/tmp/git_sensor'
        self.gitlab_url = gitlab_url
        self.ssh_key_path = ssh_key_path
        
        # Validate inputs
        if self.repo_type not in ['github', 'gitlab', 'git']:
            raise AirflowException(f"Unsupported repo_type: {self.repo_type}")
        
        # Check required dependencies
        if self.repo_type == 'github' and not HAS_GITHUB:
            raise AirflowException("PyGithub not installed. Install with: pip install PyGithub")
        
        if self.repo_type == 'gitlab' and not HAS_GITLAB:
            raise AirflowException("python-gitlab not installed. Install with: pip install python-gitlab")
        
        if self.repo_type == 'git' and not HAS_GITPYTHON:
            raise AirflowException("GitPython not installed. Install with: pip install GitPython")
    
    def poke(self, context: Context) -> bool:
        """
        Check if there are new tags in the repository.
        
        :param context: Airflow context
        :return: True if new tags found, False otherwise
        """
        self.log.info(f"Checking for new tags in {self.repo_url}")
        
        try:
            # Get current tags
            current_tags = self._get_current_tags()
            
            if not current_tags:
                self.log.warning("No tags found in repository")
                return False
            
            # Get last seen tag from XCom
            last_tag = self._get_last_tag_from_xcom(context)
            
            # Find new tags
            new_tags = self._find_new_tags(current_tags, last_tag)
            
            if new_tags:
                self.log.info(f"Found {len(new_tags)} new tag(s): {new_tags}")
                
                # Store the latest tag in XCom
                latest_tag = new_tags[0]  # Assuming tags are sorted by date (newest first)
                self._store_tag_in_xcom(context, latest_tag)
                
                # Store all new tags for downstream tasks
                context['task_instance'].xcom_push(
                    key='new_tags',
                    value=new_tags
                )
                
                return True
            else:
                self.log.info("No new tags found")
                return False
                
        except Exception as e:
            self.log.error(f"Error checking for tags: {str(e)}")
            raise AirflowException(f"Failed to check for new tags: {str(e)}")
    
    def _get_current_tags(self) -> List[Dict[str, Any]]:
        """Get current tags from the repository."""
        if self.repo_type == 'github':
            return self._get_github_tags()
        elif self.repo_type == 'gitlab':
            return self._get_gitlab_tags()
        elif self.repo_type == 'git':
            return self._get_git_tags()
        else:
            raise AirflowException(f"Unsupported repo_type: {self.repo_type}")
    
    def _get_github_tags(self) -> List[Dict[str, Any]]:
        """Get tags from GitHub repository using API."""
        try:
            github_client = Github(self.access_token) if self.access_token else Github()
            
            # Extract owner and repo from URL
            repo_path = self.repo_url.replace('https://github.com/', '').replace('.git', '')
            repo = github_client.get_repo(repo_path)
            
            tags = []
            for tag in repo.get_tags():
                tag_info = {
                    'name': tag.name,
                    'commit_sha': tag.commit.sha,
                    'commit_date': tag.commit.commit.author.date,
                    'commit_url': tag.commit.html_url,
                    'zipball_url': tag.zipball_url,
                    'tarball_url': tag.tarball_url
                }
                
                # Apply tag pattern filter if specified
                if self.tag_pattern:
                    import re
                    if not re.match(self.tag_pattern, tag.name):
                        continue
                
                tags.append(tag_info)
            
            # Sort by commit date (newest first)
            tags.sort(key=lambda x: x['commit_date'], reverse=True)
            
            return tags
            
        except Exception as e:
            self.log.error(f"Error fetching GitHub tags: {str(e)}")
            raise
    
    def _get_gitlab_tags(self) -> List[Dict[str, Any]]:
        """Get tags from GitLab repository using API."""
        try:
            gitlab_client = gitlab.Gitlab(self.gitlab_url, private_token=self.access_token)
            
            # Extract project path from URL
            repo_path = self.repo_url.replace(f'{self.gitlab_url}/', '').replace('.git', '')
            project = gitlab_client.projects.get(repo_path, lazy=True)
            
            tags = []
            for tag in project.tags.list(all=True):
                tag_info = {
                    'name': tag.name,
                    'commit_sha': tag.commit['id'],
                    'commit_date': datetime.fromisoformat(tag.commit['created_at'].replace('Z', '+00:00')),
                    'commit_url': tag.commit['web_url'],
                    'message': tag.message or '',
                    'release': tag.release
                }
                
                # Apply tag pattern filter if specified
                if self.tag_pattern:
                    import re
                    if not re.match(self.tag_pattern, tag.name):
                        continue
                
                tags.append(tag_info)
            
            # Sort by commit date (newest first)
            tags.sort(key=lambda x: x['commit_date'], reverse=True)
            
            return tags
            
        except Exception as e:
            self.log.error(f"Error fetching GitLab tags: {str(e)}")
            raise
    
    def _get_git_tags(self) -> List[Dict[str, Any]]:
        """Get tags from Git repository by cloning/fetching locally."""
        try:
            # Ensure clone directory exists
            os.makedirs(os.path.dirname(self.clone_path), exist_ok=True)
            
            self.log.info(f"Checking repository at: {self.clone_path}")
            
            # Clone or update repository
            if os.path.exists(self.clone_path):
                self.log.info("Repository exists, fetching latest changes...")
                # Repository exists, fetch latest
                repo = Repo(self.clone_path)
                origin = repo.remotes.origin
                
                # Configure SSH for fetch if needed
                if self.ssh_key_path and os.path.exists(self.ssh_key_path):
                    git_ssh_cmd = f'ssh -i {self.ssh_key_path} -o StrictHostKeyChecking=no -o UserKnownHostsFile=/dev/null -o PasswordAuthentication=no'
                    git_env = os.environ.copy()
                    git_env['GIT_SSH_COMMAND'] = git_ssh_cmd
                    with repo.git.custom_environment(**git_env):
                        origin.fetch()
                        # Also fetch tags explicitly
                        origin.fetch(tags=True)
                else:
                    origin.fetch()
                    origin.fetch(tags=True)
            else:
                self.log.info("Cloning repository...")
                # Clone repository
                if self.ssh_key_path and os.path.exists(self.ssh_key_path):
                    # Use SSH key for cloning with enhanced SSH configuration
                    git_ssh_cmd = f'ssh -i {self.ssh_key_path} -o StrictHostKeyChecking=no -o UserKnownHostsFile=/dev/null -o PasswordAuthentication=no'
                    
                    # Set Git environment with SSH command
                    git_env = os.environ.copy()
                    git_env['GIT_SSH_COMMAND'] = git_ssh_cmd
                    
                    repo = Repo.clone_from(
                        self.repo_url,
                        self.clone_path,
                        env=git_env
                    )
                else:
                    # Use HTTPS cloning
                    repo = Repo.clone_from(self.repo_url, self.clone_path)
            
            self.log.info("Reading tags from repository...")
            
            # Get tags
            tags = []
            total_tags = len(list(repo.tags))
            self.log.info(f"Found {total_tags} total tags in repository")
            
            for tag_ref in repo.tags:
                try:
                    commit = tag_ref.commit
                    tag_info = {
                        'name': tag_ref.name,
                        'commit_sha': commit.hexsha,
                        'commit_date': datetime.fromtimestamp(commit.committed_date),
                        'commit_message': commit.message.strip(),
                        'author': commit.author.name,
                        'author_email': commit.author.email
                    }
                    
                    self.log.info(f"Processing tag: {tag_ref.name}")
                    
                    # Apply tag pattern filter if specified
                    if self.tag_pattern and self.tag_pattern.strip():
                        import re
                        if not re.match(self.tag_pattern, tag_ref.name):
                            self.log.info(f"Tag {tag_ref.name} filtered out by pattern: {self.tag_pattern}")
                            continue
                    
                    tags.append(tag_info)
                    
                except Exception as e:
                    self.log.warning(f"Error processing tag {tag_ref.name}: {str(e)}")
                    continue
            
            self.log.info(f"Processed {len(tags)} tags after filtering")
            
            # Sort by commit date (newest first)
            tags.sort(key=lambda x: x['commit_date'], reverse=True)
            
            if tags:
                self.log.info(f"Returning {len(tags)} tags, latest: {tags[0]['name']}")
            else:
                self.log.warning("No tags found after processing!")
            
            return tags
            
        except Exception as e:
            self.log.error(f"Error fetching Git tags: {str(e)}")
            raise
    
    def _get_last_tag_from_xcom(self, context: Context) -> Optional[str]:
        """Get the last seen tag from XCom."""
        try:
            task_instance = context['task_instance']
            last_tag = task_instance.xcom_pull(key=self.last_tag_xcom_key)
            self.log.info(f"Last seen tag from XCom: {last_tag}")
            return last_tag
        except Exception as e:
            self.log.warning(f"Could not retrieve last tag from XCom: {str(e)}")
            return None
    
    def _store_tag_in_xcom(self, context: Context, tag_name: str):
        """Store the tag name in XCom for future reference."""
        try:
            task_instance = context['task_instance']
            task_instance.xcom_push(key=self.last_tag_xcom_key, value=tag_name)
            self.log.info(f"Stored tag '{tag_name}' in XCom with key '{self.last_tag_xcom_key}'")
        except Exception as e:
            self.log.error(f"Failed to store tag in XCom: {str(e)}")
    
    def _find_new_tags(self, current_tags: List[Dict[str, Any]], last_tag: Optional[str]) -> List[str]:
        """Find new tags since the last seen tag."""
        if not last_tag:
            # If no last tag, consider only the most recent tag as new
            return [current_tags[0]['name']] if current_tags else []
        
        new_tags = []
        for tag_info in current_tags:
            if tag_info['name'] == last_tag:
                break
            new_tags.append(tag_info['name'])
        
        return new_tags


# Register the plugin
class GitTagSensorPlugin:
    """Plugin class to register the GitTagSensor."""
    
    name = "git_tag_sensor"
    operators = [GitTagSensor]
    sensors = [GitTagSensor]
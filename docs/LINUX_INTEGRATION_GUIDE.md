# OpenMetadata Contract Loader - Airflow Integration Guide
## Linux/Kubernetes Environment

Ce guide décrit l'intégration complète entre Airflow (avec Kubernetes Executor) et OpenMetadata Contract Loader dans un environnement Linux.

## Architecture

```
Git Repository (Tags) 
    ↓
Airflow DAG (Kubernetes Pod)
    ↓
GitTagSensor → Clone → Analyze → Load to OpenMetadata
    ↓
OpenMetadata (Container)
```

## Configuration Système

### 1. Prérequis

- Airflow avec Kubernetes Executor
- Python 3.8+ avec venv
- Git disponible dans les pods Airflow
- Connectivité vers OpenMetadata
- Variables Airflow configurées

### 2. Déploiement du Contract Loader

```bash
# Dans le pod Airflow ou le système où Airflow s'exécute
chmod +x /opt/airflow/dags/scripts/deploy_contract_loader.sh
/opt/airflow/dags/scripts/deploy_contract_loader.sh
```

Le script configure automatiquement :
- Virtual environment Python dédié
- Clone du repository contract loader
- Installation des dépendances
- Configuration des variables Airflow
- Tests de santé

### 3. Structure des Répertoires

```
/opt/airflow/
├── venvs/
│   └── contract-loader/          # Virtual environment dédié
│       └── bin/python            # Python executable
├── repos/
│   └── openmetadata-data-contract-loader/  # Repository cloné
│       ├── src/
│       ├── requirements.txt
│       └── .env.airflow          # Configuration Airflow
├── scripts/
│   └── health_check_loader.py    # Script de vérification
└── dags/
    └── git_tag_monitor_dag.py    # DAG principal
```

## Configuration Airflow

### 1. Variables Requises

Configurez ces variables dans l'interface Airflow ou via CLI :

```bash
# Variables OpenMetadata
airflow variables set openmetadata_host "http://openmetadata:8585"
airflow variables set openmetadata_token "your-token-here"

# Variables Contract Loader
airflow variables set contract_loader_venv "/opt/airflow/venvs/contract-loader/bin/python"
airflow variables set contract_loader_repo "/opt/airflow/repos/openmetadata-data-contract-loader"
airflow variables set contract_loader_timeout "600"

# Variables Git
airflow variables set git_repo_url "git@github.com:your-org/contracts-repo.git"
airflow variables set git_ssh_key_path "/opt/airflow/ssh/id_rsa"
```

### 2. Secrets et Configuration

Créez un ConfigMap ou Secret pour les configurations sensibles :

```yaml
apiVersion: v1
kind: Secret
metadata:
  name: openmetadata-config
type: Opaque
stringData:
  openmetadata_token: "your-openmetadata-jwt-token"
  git_ssh_key: |
    -----BEGIN OPENSSH PRIVATE KEY-----
    your-ssh-private-key-here
    -----END OPENSSH PRIVATE KEY-----
```

## Fonctionnement du DAG

### 1. Flux d'Exécution

1. **GitTagSensor** : Surveille les nouveaux tags Git
2. **clone_repository** : Clone le repository avec le nouveau tag
3. **contract_loader** : Analyse les contrats trouvés
4. **load_contracts_to_openmetadata** : Charge les contrats dans OpenMetadata
5. **notify_completion** : Notifie la completion

### 2. Tâche de Chargement OpenMetadata

```python
# Configuration de l'environnement virtuel
venv_python = '/opt/airflow/venvs/contract-loader/bin/python'
loader_path = '/opt/airflow/repos/openmetadata-data-contract-loader'

# Commande d'exécution
cmd = [
    venv_python, '-m', 'src.cli.main', 'batch',
    '--source-path', contracts_path,
    # '--dry-run'  # Supprimez pour le chargement réel
]

# Variables d'environnement
env = {
    'AIRFLOW_RUN_ID': context['run_id'],
    'OPENMETADATA_HOST': Variable.get('openmetadata_host'),
    'OPENMETADATA_TOKEN': Variable.get('openmetadata_token'),
    'LOG_LEVEL': 'INFO'
}
```

## Monitoring et Débogage

### 1. Vérification de Santé

```bash
# Vérifier l'installation
python /opt/airflow/scripts/health_check_loader.py

# Tester le CLI manuellement
/opt/airflow/venvs/contract-loader/bin/python -m src.cli.main --help

# Tester une commande batch
/opt/airflow/venvs/contract-loader/bin/python -m src.cli.main batch \
    --source-path /path/to/contracts \
    --dry-run
```

### 2. Logs et Debugging

```bash
# Logs du DAG
kubectl logs -n airflow deployment/airflow-scheduler -f

# Logs des tâches spécifiques
kubectl logs -n airflow -l airflow-worker=true -f

# Logs du contract loader
tail -f /opt/airflow/repos/openmetadata-data-contract-loader/logs/loader.log
```

### 3. Commandes de Debugging

```bash
# Vérifier la connectivité OpenMetadata
curl -H "Authorization: Bearer $OPENMETADATA_TOKEN" \
     http://openmetadata:8585/api/v1/system/version

# Tester Git depuis le pod
git ls-remote git@github.com:your-org/contracts-repo.git

# Vérifier l'environnement Python
/opt/airflow/venvs/contract-loader/bin/python -c "import requests; print('OK')"
```

## Résolution de Problèmes

### 1. Problèmes Fréquents

#### Virtual Environment Manquant
```bash
# Re-déployer le contract loader
/opt/airflow/dags/scripts/deploy_contract_loader.sh
```

#### Erreur de Permissions Git
```bash
# Vérifier les clés SSH
ssh-add -l
ssh -T git@github.com
```

#### Timeout OpenMetadata
```bash
# Augmenter le timeout
airflow variables set contract_loader_timeout "1200"
```

### 2. Modes de Débogage

#### Mode Dry-Run
Modifiez le DAG pour activer le dry-run :
```python
cmd = [
    venv_python, '-m', 'src.cli.main', 'batch',
    '--source-path', contracts_path,
    '--dry-run'  # Active le mode test
]
```

#### Mode Verbose
```python
env.update({
    'LOG_LEVEL': 'DEBUG',
    'VERBOSE': 'true'
})
```

## Optimisations Performance

### 1. Configuration Kubernetes

```yaml
# airflow-worker-configmap.yaml
apiVersion: v1
kind: ConfigMap
metadata:
  name: airflow-worker-config
data:
  airflow.cfg: |
    [kubernetes]
    worker_container_repository = apache/airflow
    worker_container_tag = 2.5.0
    namespace = airflow
    
    [kubernetes_executor]
    multi_namespace_mode = False
    in_cluster = True
```

### 2. Ressources Pod

```yaml
# Dans la configuration du KubernetesExecutor
resources:
  requests:
    memory: "512Mi"
    cpu: "500m"
  limits:
    memory: "2Gi"
    cpu: "1000m"
```

### 3. Cache et Optimisations

```bash
# Cache pip dans le virtual environment
pip config set global.cache-dir /opt/airflow/cache/pip

# Parallélisation des contrats
export PARALLEL_WORKERS=3
```

## Sécurité

### 1. Isolation des Environnements

- Virtual environment dédié par projet
- Variables Airflow sécurisées
- Secrets Kubernetes pour les tokens
- SSH keys montées via volumes

### 2. Permissions

```bash
# Permissions recommandées
chmod 700 /opt/airflow/ssh/
chmod 600 /opt/airflow/ssh/id_rsa
chmod 755 /opt/airflow/venvs/contract-loader/
```

## Tests d'Intégration

### 1. Test Complet

```bash
# Test end-to-end
airflow dags test git_tag_monitor_dag 2024-01-01

# Test d'une tâche spécifique
airflow tasks test git_tag_monitor_dag load_contracts_to_openmetadata 2024-01-01
```

### 2. Validation des Résultats

```python
# Vérifier dans OpenMetadata
curl -H "Authorization: Bearer $TOKEN" \
     "http://openmetadata:8585/api/v1/tables?service=your-service"
```

## Maintenance

### 1. Mises à Jour

```bash
# Mise à jour du contract loader
cd /opt/airflow/repos/openmetadata-data-contract-loader
git pull origin main
/opt/airflow/venvs/contract-loader/bin/pip install -r requirements.txt

# Redémarrer les workers Airflow
kubectl rollout restart deployment/airflow-worker -n airflow
```

### 2. Nettoyage

```bash
# Nettoyer les repositories clonés anciens
find /tmp -name "contract-*" -type d -mtime +7 -exec rm -rf {} \;

# Nettoyer les logs
find /opt/airflow -name "*.log" -mtime +30 -delete
```

Cette configuration Linux/Kubernetes est optimisée pour la production avec une isolation appropriée, une gestion des erreurs robuste, et des capacités de monitoring complètes.
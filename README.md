# Plateforme Big Data pour l'analyse des ventes et la prévision de la demande (e-commerce)

Projet « Processus décisionnel Big Data » (EMSI). Architecture **Lambda** organisée en **médaillon**
(Bronze, Silver, Gold) sur Delta Lake. Données : jeu public Olist (e-commerce brésilien) et flux simulé.

## Architecture

PostgreSQL (Olist) → Debezium (CDC) → Kafka ← générateur de commandes
→ Spark (batch et streaming) → Delta Lake sur MinIO (Bronze, Silver, Gold)
→ Great Expectations (porte qualité) · Spark MLlib + MLflow (prévision de la demande à 4 semaines)
→ Airflow (orchestration) → PostgreSQL de restitution → Superset (dashboard) et Grafana (temps réel).

Schéma : `docs/architecture.png`.

## Prérequis

- Windows avec PowerShell, Docker Desktop (8 Go de RAM au minimum alloués, 12 Go conseillés), Git, [uv](https://docs.astral.sh/uv/)
- Environ 15 Go de disque et une connexion stable pour le premier lancement (images et jars volumineux)

## Installation

```powershell
git clone https://github.com/ladykop/e-comerce-bigdata.git
cd e-comerce-bigdata
powershell -ExecutionPolicy Bypass -File .\setup.ps1
# Placer le jeu Olist (Kaggle : "Brazilian E-Commerce Public Dataset by Olist") dans data\olist
docker compose -f docker/docker-compose.yml up -d --build
uv sync
uv run ingestion/load_olist.py
docker compose -f docker/docker-compose.yml exec -T postgres psql -U shop -d postgres -c "CREATE DATABASE restitution;"
Get-Content restitution\init.sql | docker compose -f docker/docker-compose.yml exec -T postgres psql -U shop -d restitution
curl.exe -X POST -H "Content-Type: application/json" --data "@ingestion/debezium-olist.json" http://localhost:8083/connectors
uv run ingestion/order_generator.py --rate 50 --count 500 --bad-rate 0.1
```

## Exécution

1. Ouvrir Airflow (http://localhost:8080). Mot de passe de `admin` :
   `docker compose -f docker/docker-compose.yml exec -T airflow cat /opt/airflow/standalone_admin_password.txt`
2. Déclencher le DAG `bigdata_pipeline` (environ 20 minutes).
3. Après la première exécution, créer les vues et les droits :

```powershell
Get-Content restitution\views.sql | docker compose -f docker/docker-compose.yml exec -T postgres psql -U shop -d restitution
Get-Content restitution\catalog_views.sql | docker compose -f docker/docker-compose.yml exec -T postgres psql -U shop -d restitution
Get-Content gouvernance\security.sql | docker compose -f docker/docker-compose.yml exec -T postgres psql -U shop -d postgres
```

## Interfaces (identifiants de développement)

| Outil | Adresse | Identifiants |
|---|---|---|
| Airflow | http://localhost:8080 | admin / voir ci-dessus |
| Superset | http://localhost:8088 | admin / admin |
| Grafana | http://localhost:3000 | admin / admin |
| MLflow | http://localhost:5000 | |
| MinIO | http://localhost:9001 | minioadmin / minioadmin |
| Spark UI | http://localhost:4040 | |

## Démonstrations

- **Porte qualité** : corrompre une commande (`UPDATE orders SET order_status='statut_bidon' ...`), déclencher le DAG
  et constater que `quality_gate` échoue et que la promotion vers Silver n'a pas lieu.
- **Monitoring temps réel** : `uv run ingestion/order_generator.py --rate 20 --bad-rate 0.1` avec le job `monitor_stream.py`
  (voir `docs/`).
- **Droit à l'effacement** : `gouvernance/erase_customer.sql` et `spark/jobs/erase_customer.py`.

## Structure du dépôt

`ingestion/` (chargement Olist, générateur, connecteur Debezium) · `spark/jobs/` (Bronze, Silver, Gold, ML, monitoring)
· `common/` (logique partagée batch et speed, pseudonymisation, catalogue) · `quality/` (Great Expectations)
· `airflow/dags/` · `restitution/` (vues SQL) · `gouvernance/` (sécurité, effacement) · `docker/` · `docs/`.

## Résultats et limites

- Prévision de la demande à 4 semaines : la moyenne mobile (WAPE 27,8 %) reste meilleure que le GBT MLlib (32,9 %) sur les 8 semaines de test.
- Les volumes de la voie speed sont synthétiques.
- Comptes et mots de passe de développement, sans chiffrement ni coffre de secrets.
- Voir `docs/registre_traitements.md` pour la conformité RGPD et ses limites.

## Dépannage

- **Kafka Connect s'arrête avec une erreur sur `cleanup.policy=compact`** : recréer les trois topics internes
  (`connect_configs`, `connect_offsets`, `connect_status`) en mode compact (voir `docs/`).
- **Un conteneur manque de mémoire** : augmenter la mémoire de Docker Desktop, ou arrêter `mlflow` et `superset` quand on ne s'en sert pas.
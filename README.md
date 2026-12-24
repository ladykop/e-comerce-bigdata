# Registre des traitements (art. 30 RGPD)

Projet pédagogique : plateforme Big Data d'analyse des ventes et de prévision de la demande (e-commerce).
Données : jeu public Olist (e-commerce brésilien). Olist a déjà anonymisé ses identifiants à l'origine ; le projet
traite néanmoins ces données comme si c'étaient de vraies données personnelles, pour appliquer la démarche complète.

## Fiche 1 : analyse des ventes et prévision de la demande

| Rubrique | Contenu |
|---|---|
| Responsable du traitement | À compléter (projet pédagogique, trinôme EMSI) |
| Finalités | Analyser les ventes ; prévoir la demande par catégorie ; contrôler la qualité des données ; surveiller le flux de commandes |
| Base légale (hypothèse à faire valider) | Intérêt légitime (art. 6.1.f) : pilotage de l'activité commerciale |
| Personnes concernées | Clients d'un site e-commerce |
| Catégories de données | Identifiant client (pseudonymisé), état de résidence. En zone brute uniquement : identifiant en clair, code postal, ville |
| Données sensibles (art. 9) | Aucune |
| Destinataires | Équipe projet (rôles A, B, C). Les dashboards (Superset, Grafana) ne contiennent aucun identifiant client |
| Transferts hors UE | Aucun (exécution locale) |

## Durées de conservation

| Zone | Durée cible | Mise en œuvre |
|---|---|---|
| Messages Kafka | 7 jours | Rétention par défaut de Kafka |
| Bronze CDC | 7 jours au plus | Reconstruit depuis Kafka à chaque exécution |
| Bronze flux temps réel | 30 jours | **Documenté seulement** : table en ajout, sans purge automatique |
| Silver | 24 mois | **Documenté seulement** : pas de purge automatique |
| Gold, restitution, MLflow | Illimitée | Agrégats sans donnée personnelle |

## Mesures de sécurité et de conformité

| Mesure | État |
|---|---|
| Pseudonymisation des identifiants clients (SHA-256 salé) en Silver et au-delà | Implémentée |
| Minimisation : suppression du code postal et de la ville en Silver ; Gold ne conserve que l'état | Implémentée |
| Purge physique des anciennes versions Delta (VACUUM) | Implémentée (job `vacuum_silver.py`) |
| Contrôle qualité bloquant avant promotion (Great Expectations, intégrité référentielle) | Implémentée |
| Rôle PostgreSQL en lecture seule pour la restitution, base source inaccessible à ce rôle | Implémentée |
| Compte MinIO sans accès à la zone Bronze | Implémentée |
| Secrets hors dépôt Git (sel, clé Superset) | Implémentée |
| Catalogue de métadonnées avec classification des colonnes (24 tables, 182 colonnes) | Implémentée |
| Droit à l'effacement : suppression à la source, propagation CDC, effacement des tables temps réel | Implémentée (job `erase_customer.py`) |
| Chiffrement au repos et en transit | **Non implémentée** (local, HTTP) |
| Journal des accès | **Non implémentée** |
| Gestion des secrets (coffre) et comptes nominatifs | **Non implémentée** (comptes de développement) |
| Analyse d'impact (AIPD) | **Non réalisée** (non requise pour ce jeu de données) |

## Droits des personnes

| Droit | Mise en œuvre |
|---|---|
| Effacement (art. 17) | Suppression à la source, propagation par CDC vers Silver ; job d'effacement pour les tables temps réel ; purge physique. Les messages bruts restent dans Kafka jusqu'à la fin de la rétention (7 jours), délai compatible avec l'échéance légale d'un mois |
| Rectification (art. 16) | Correction à la source, propagée par CDC |
| Accès (art. 15) | Recherche par identifiant en zone Bronze (accès restreint) |

## Limites connues

- Pseudonymisation, et non anonymisation : avec le sel et la source, une ré-identification reste possible.
- Un simple hachage salé est moins robuste qu'un HMAC dont la clé est gérée par un service dédié.
- Le journal de transactions Delta conserve des statistiques (valeurs min et max) des anciennes versions.
- Les durées de conservation de Bronze (flux) et de Silver ne sont pas appliquées automatiquement.
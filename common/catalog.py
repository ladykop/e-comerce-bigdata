A = "Membre A (ingestion, lakehouse, qualité)"
B = "Membre B (analytics, ML)"
C = "Membre C (orchestration, restitution, gouvernance)"

TABLES = {}

# --- Bronze : messages bruts ---
FR = {"orders": "commandes", "order_items": "lignes de commande", "order_payments": "paiements",
      "customers": "clients", "products": "produits", "sellers": "vendeurs"}
for t, d in FR.items():
    TABLES[f"bronze/cdc_{t}"] = dict(
        layer="bronze", description=f"Messages Debezium bruts ({d}), sans transformation",
        source="PostgreSQL via Debezium et Kafka", owner=A, refresh="DAG, à chaque exécution",
        personal_data="oui, identifiants bruts" if t in ("orders", "customers") else "non",
        access="restreint (rôle d'ingénierie)")
TABLES["bronze/stream_orders"] = dict(
    layer="bronze", description="Événements de commande bruts du flux temps réel",
    source="Générateur Python via Kafka", owner=A, refresh="en continu ou par DAG",
    personal_data="oui, identifiants bruts", access="restreint (rôle d'ingénierie)")
TABLES["bronze/ref_category"] = dict(
    layer="bronze", description="Traduction des catégories de produits (fichier Olist)",
    source="Fichier CSV Olist", owner=A, refresh="par DAG", personal_data="non", access="interne")

# --- Silver : données nettoyées et contrôlées ---
for t, d in FR.items():
    TABLES[f"silver/{t}"] = dict(
        layer="silver", description=f"{d.capitalize()} nettoyées, dédoublonnées, typées, contrôlées (Great Expectations)",
        source="Bronze (CDC)", owner=A, refresh="DAG, après la porte qualité",
        personal_data="oui, pseudonymisées" if t in ("orders", "customers") else "non",
        access="interne")
TABLES["silver/ref_category"] = dict(
    layer="silver", description="Référentiel des catégories (portugais vers anglais)",
    source="Bronze", owner=A, refresh="par DAG", personal_data="non", access="interne")
TABLES["silver/stream_orders"] = dict(
    layer="silver", description="Commandes temps réel valides, dédoublonnées",
    source="Bronze (flux)", owner=A, refresh="par DAG ou en continu",
    personal_data="oui, pseudonymisées", access="interne")
TABLES["silver/stream_orders_rejected"] = dict(
    layer="silver", description="Commandes temps réel rejetées, avec la raison du rejet (quarantaine)",
    source="Bronze (flux)", owner=A, refresh="par DAG ou en continu",
    personal_data="oui, pseudonymisées", access="interne")

# --- Gold : tables métier ---
GOLD = {
    "sales_weekly_category": ("Ventes hebdomadaires par catégorie, voie batch (historique)", B),
    "sales_weekly_category_speed": ("Ventes hebdomadaires par catégorie, voie speed (temps réel)", B),
    "sales_serving": ("Vue de service : fusion batch + speed (le batch fait foi)", B),
    "fact_sales": ("Table de faits : un article vendu par ligne", B),
    "sales_cube": ("Cube analytique (mois, catégorie, état), sous-totaux inclus", B),
    "ml_features": ("Variables du modèle de prévision (retards, moyennes, calendrier)", B),
    "demand_forecast": ("Prévisions de demande et baselines sur la période de test", B),
}
for t, (d, o) in GOLD.items():
    TABLES[f"gold/{t}"] = dict(layer="gold", description=d, source="Silver", owner=o,
                               refresh="DAG, après Silver", personal_data="non", access="large (restitution)")

# --- Colonnes : (description, classe de données personnelles) ---
PII_RAW, PSEUDO, QUASI, GEO, NONE = ("identifiant direct brut", "pseudonyme",
                                     "quasi-identifiant", "geographie large", "aucune")
COLUMNS = {
    # Bronze
    "key": ("Clé du message Kafka", NONE), "value": ("Message JSON brut (contient les identifiants clients en clair)", PII_RAW),
    "topic": ("Topic Kafka d'origine", NONE), "partition": ("Partition Kafka", NONE),
    "offset": ("Position du message dans la partition", NONE), "kafka_ts": ("Horodatage Kafka", NONE),
    "ingestion_ts": ("Horodatage d'ingestion dans le lakehouse", NONE), "source": ("Origine de la donnée", NONE),
    # Commandes
    "order_id": ("Identifiant de commande", NONE),
    "customer_id": ("Identifiant client (pseudonymisé : SHA-256 salé)", PSEUDO),
    "order_status": ("Statut de la commande", NONE),
    "order_purchase_timestamp": ("Date d'achat", NONE), "order_approved_at": ("Date d'approbation", NONE),
    "order_delivered_carrier_date": ("Date de remise au transporteur", NONE),
    "order_delivered_customer_date": ("Date de livraison au client", NONE),
    "order_estimated_delivery_date": ("Date de livraison estimée", NONE),
    "silver_ts": ("Horodatage de traitement Silver", NONE),
    # Lignes de commande et paiements
    "order_item_id": ("Rang de l'article dans la commande", NONE), "product_id": ("Identifiant produit", NONE),
    "seller_id": ("Identifiant vendeur", NONE), "shipping_limit_date": ("Date limite d'expédition", NONE),
    "price": ("Prix de l'article (R$)", NONE), "freight_value": ("Frais de port (R$)", NONE),
    "payment_sequential": ("Rang du paiement", NONE), "payment_type": ("Mode de paiement", NONE),
    "payment_installments": ("Nombre d'échéances", NONE), "payment_value": ("Montant payé (R$)", NONE),
    # Clients et vendeurs
    "customer_unique_id": ("Identifiant unique du client (pseudonymisé)", PSEUDO),
    "customer_zip_code_prefix": ("Préfixe du code postal du client", QUASI),
    "customer_city": ("Ville du client", QUASI), "customer_state": ("État du client", GEO),
    "seller_zip_code_prefix": ("Préfixe du code postal du vendeur", QUASI),
    "seller_city": ("Ville du vendeur", QUASI), "seller_state": ("État du vendeur", GEO),
    # Produits et référentiel
    "product_category_name": ("Catégorie en portugais", NONE), "product_category_name_english": ("Catégorie en anglais", NONE),
    "category_en": ("Catégorie en anglais", NONE),
    "product_name_lenght": ("Longueur du nom du produit", NONE),
    "product_description_lenght": ("Longueur de la description", NONE),
    "product_photos_qty": ("Nombre de photos", NONE), "product_weight_g": ("Poids (g)", NONE),
    "product_length_cm": ("Longueur (cm)", NONE), "product_height_cm": ("Hauteur (cm)", NONE),
    "product_width_cm": ("Largeur (cm)", NONE),
    # Flux temps réel
    "category": ("Catégorie du produit (anglais)", NONE), "quantity": ("Quantité commandée", NONE),
    "unit_price": ("Prix unitaire (R$)", NONE), "total": ("Montant total de la commande (R$)", NONE),
    "event_ts": ("Horodatage de l'événement", NONE), "reject_reason": ("Raison du rejet", NONE),
    # Gold
    "week": ("Lundi de la semaine", NONE), "month": ("Mois (AAAA-MM), ou numéro du mois pour les variables ML", NONE),
    "units": ("Unités vendues", NONE), "orders": ("Nombre de commandes", NONE),
    "revenue": ("Chiffre d'affaires (R$)", NONE), "avg_price": ("Prix moyen (R$)", NONE),
    "layer": ("Voie d'origine (batch ou speed)", NONE), "gold_ts": ("Horodatage de traitement Gold", NONE),
    "g_month": ("1 si le mois est agrégé (sous-total)", NONE), "g_category": ("1 si la catégorie est agrégée", NONE),
    "g_state": ("1 si l'état est agrégé", NONE),
    "lag_4": ("Ventes il y a 4 semaines", NONE), "lag_5": ("Ventes il y a 5 semaines", NONE),
    "lag_6": ("Ventes il y a 6 semaines", NONE), "lag_7": ("Ventes il y a 7 semaines", NONE),
    "mean4": ("Moyenne mobile sur 4 semaines", NONE), "mean8": ("Moyenne mobile sur 8 semaines", NONE),
    "trend": ("Rapport entre moyennes court et long terme", NONE),
    "weekofyear": ("Numéro de semaine", NONE), "is_black_friday": ("1 pour la semaine du Black Friday", NONE),
    "prediction": ("Prévision du modèle GBT", NONE), "pred_naive": ("Baseline : comme il y a 4 semaines", NONE),
    "pred_mean4": ("Baseline : moyenne mobile", NONE),
}
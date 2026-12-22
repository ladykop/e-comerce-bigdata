import os

from pyspark.sql import Column
from pyspark.sql import functions as F


def pseudonymize(col_name: str) -> Column:
    """Hachage SHA-256 salé d'un identifiant. Une valeur nulle reste nulle."""
    salt = os.environ.get("PII_SALT")
    if not salt:
        raise RuntimeError("PII_SALT manquant : définis-le dans docker/.env")
    return F.sha2(F.concat(F.lit(salt), F.col(col_name).cast("string")), 256)
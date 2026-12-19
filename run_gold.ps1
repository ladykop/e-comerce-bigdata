$jobs = "ref_category.py","gold_sales_weekly.py","gold_sales_speed.py","gold_serving.py","gold_cube.py"

foreach ($j in $jobs) {
  if (-not (Test-Path "spark/jobs/$j")) { Write-Host "FICHIER MANQUANT : spark/jobs/$j"; exit 1 }
}
if (-not (Test-Path "common/gold.py")) { Write-Host "FICHIER MANQUANT : common/gold.py"; exit 1 }

foreach ($j in $jobs) {
  Write-Host "=== $j ==="
  docker compose -f docker/docker-compose.yml exec -T -e SPARK_SUBMIT_OPTS="-Djava.net.preferIPv4Stack=true" spark /opt/spark/bin/spark-submit "/opt/jobs/$j" 2>$null
  if ($LASTEXITCODE -ne 0) { Write-Host "ECHEC de $j : relance-le seul, sans 2>null, pour voir l'erreur"; exit 1 }
}
Write-Host "Gold termine"

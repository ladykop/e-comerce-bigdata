$compose = "docker/docker-compose.yml"
$opts = "-Djava.net.preferIPv4Stack=true"

Write-Host "1/3 Silver -> zone de transit"
docker compose -f $compose exec -T -e SPARK_SUBMIT_OPTS=$opts spark /opt/spark/bin/spark-submit /opt/jobs/silver_cdc.py 2>$null
if ($LASTEXITCODE -ne 0) { Write-Host "Echec du job Silver"; exit 1 }

Write-Host "2/3 Controle qualite (Great Expectations)"
uv run quality/validate_silver.py silver_staging
if ($LASTEXITCODE -ne 0) { Write-Host "QUALITE EN ECHEC : promotion annulee, Silver inchange"; exit 1 }

Write-Host "3/3 Promotion vers Silver"
docker compose -f $compose exec -T -e SPARK_SUBMIT_OPTS=$opts spark /opt/spark/bin/spark-submit /opt/jobs/promote_silver.py 2>$null
if ($LASTEXITCODE -ne 0) { Write-Host "Echec de la promotion"; exit 1 }
Write-Host "Silver mis a jour"
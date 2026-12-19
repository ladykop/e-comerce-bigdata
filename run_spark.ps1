param([string]$job)
docker compose -f docker/docker-compose.yml exec -T -e SPARK_SUBMIT_OPTS="-Djava.net.preferIPv4Stack=true" spark /opt/spark/bin/spark-submit "/opt/jobs/$job" 2>$null

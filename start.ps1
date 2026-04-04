Write-Host "Starting Fraud Detection Pipeline..." -ForegroundColor Green

Write-Host "Starting containers..." -ForegroundColor Yellow
docker compose up -d
Start-Sleep -Seconds 20

Write-Host "Retraining model..." -ForegroundColor Yellow
docker exec spark-master python3 /opt/models/train_model.py

Write-Host "Clearing checkpoint..." -ForegroundColor Yellow
docker exec spark-master rm -rf /tmp/checkpoint

Write-Host "Starting transaction generator in new window..." -ForegroundColor Yellow
Start-Process powershell -ArgumentList "-NoExit", "-Command", "cd D:\bigdata; python producer\transaction_generator.py"

Start-Sleep -Seconds 5

Write-Host "Submitting Spark job..." -ForegroundColor Yellow
docker exec spark-master /opt/spark/bin/spark-submit `
  --master spark://spark-master:7077 `
  --jars /opt/spark_jobs/spark-sql-kafka.jar,/opt/spark_jobs/kafka-clients.jar,/opt/spark_jobs/spark-token-provider.jar,/opt/spark_jobs/commons-pool2.jar `
  /opt/spark_jobs/fraud_detector.py
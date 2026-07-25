FOG AND EDGE COMPUTING - CA PROJECT
Environmental Sensor Monitoring on AWS
=======================================

PREREQUISITES
--------------
- Docker + Docker Compose (for the sensor/fog layer)
- Python 3.12
- AWS account with credentials configured (aws configure)
- AWS SAM CLI (pip install aws-sam-cli)


PART 1 - DEPLOY THE CLOUD BACKEND (do this first)
---------------------------------------------------
1. cd backend
2. sam build
3. sam deploy --guided
   - Stack name: fec-backend
   - AWS Region: eu-west-1 (or your preference)
   - Confirm changes: Y
   - Allow SAM to create IAM roles: Y
   - Save arguments to samconfig.toml: Y
4. Note the three stack Outputs printed at the end of deploy:
     IngestUrl      -> used by the fog node (CLOUD_ENDPOINT)
     QueryUrl        -> used by the dashboard
     DashboardUrl    -> the S3 static website you can also open directly

5. Upload the dashboard:
     aws s3 sync ../dashboard/ s3://<DashboardBucket-name-from-output>/
   (Or just open dashboard/index.html locally in a browser and paste the QueryUrl into the input box - no upload needed for local testing.)


PART 2 - RUN THE SENSOR + FOG LAYER LOCALLY
----------------------------------------------
1. From the project root, export the ingest URL from Part 1:
     export CLOUD_ENDPOINT="https://xxxx.execute-api.eu-west-1.amazonaws.com/ingest"
2. docker compose up --build
   This starts:
     - mosquitto      : local MQTT broker
     - sensors        : 5 simulated environmental sensors publishing over MQTT
     - fog            : fog node subscribing to sensor topics, processing at
                         the edge, and dispatching batches to CLOUD_ENDPOINT
3. Watch the logs - you should see sensor readings, then batched
   dispatch confirmations from the fog node every ~5 seconds.


PART 3 - VIEW THE DASHBOARD
------------------------------
Open dashboard/index.html in a browser (or the DashboardUrl from Part 1's
outputs), paste the QueryUrl into the "API endpoint" box, and click
Connect. Five live charts (temperature, humidity, CO2, air quality,
noise) will update every 5 seconds, with anomaly counts shown per card.


PROJECT STRUCTURE
--------------------
sensors/          - sensor simulator + config (5 sensor types)
fog/              - virtual fog node (edge processing + dispatch)
backend/          - AWS SAM template + 3 Lambda functions (ingest/process/query)
dashboard/        - static HTML/JS dashboard (Chart.js)
.github/workflows - CI/CD pipeline (GitHub Actions -> SAM deploy)
docker-compose.yml - local sensor + fog stack


TEARDOWN
----------
sam delete --stack-name fec-backend
docker compose down

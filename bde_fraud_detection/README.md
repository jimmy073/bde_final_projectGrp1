# Jimmy Group — Real-Time E-Commerce Order Fraud Detection & Analytics

**Big Data Essentials Course Project — May 2026**
**Lecturer:** Dr. Kundan Kumar

## Case Study

We built an end-to-end real-time data pipeline that ingests e-commerce order events,
scores each order for **fraud risk** using a machine learning model trained with Apache
Spark MLlib, stores the results in MySQL/AWS RDS, and visualizes live insights on a Django
web dashboard.

This case study was chosen because it naturally exercises every required technology
(HDFS storage, Kafka streaming, PySpark Structured Streaming, MLlib classification,
relational storage, and a live dashboard) around a single, coherent, realistic business
problem that a real e-commerce company would care about.

## Architecture

```
                 ┌─────────────┐
  Historical     │    HDFS     │  raw order history (>=1GB)
  order data ───▶│ (Hadoop)    │
                 └──────┬──────┘
                        │
              ┌─────────▼─────────┐
              │  MLlib Training    │  (spark/train_model.py)
              │  Random Forest     │  Trains + saves a fraud-classification
              │  Classifier        │  pipeline model to HDFS
              └─────────┬─────────┘
                        │ (model artifact)
                        │
  ┌──────────┐   ┌──────▼───────────┐    ┌──────────────┐    ┌─────────────┐
  │  Kafka   │──▶│ PySpark          │───▶│ MySQL /      │───▶│   Django    │
  │ Producer │   │ Structured       │    │ AWS RDS      │    │  Dashboard  │
  │(replays  │   │ Streaming        │    │(order_       │    │ (live KPIs, │
  │ orders)  │   │ Consumer:        │    │ predictions) │    │  charts,    │
  │          │   │ loads model,     │    │              │    │  live feed) │
  │  Kafka   │   │ scores each      │    │              │    │             │
  │  Topic   │   │ streaming order  │    │              │    │             │
  └──────────┘   └──────────────────┘    └──────────────┘    └─────────────┘
```

## Directory Structure

```
jimmy_project/
├── data/
│   └── data_generator.py          # Generates the synthetic order dataset (scalable to 1GB+)
├── hdfs/
│   └── hdfs_setup.sh              # Creates HDFS dirs, uploads the dataset
├── kafka/
│   ├── create_topic.sh            # Creates the "ecommerce-orders" Kafka topic
│   └── kafka_producer.py          # Streams order events into Kafka (from HDFS or local)
├── spark/
│   ├── train_model.py             # MLlib pipeline: trains + evaluates + saves the fraud model
│   ├── streaming_consumer.py      # Structured Streaming: Kafka -> features -> model -> MySQL/RDS
│   └── fraud_rf_model/            # The trained model artifact (produced by train_model.py)
├── django_dashboard/              # Full Django project (the web dashboard)
│   ├── manage.py
│   ├── dashboard_project/         # Django settings/urls
│   ├── orders/                    # The dashboard app (models, views, templates, admin)
│   └── dashboard_seed_data.csv    # Sample scored orders, for local demo/grading
├── requirements.txt                # Python deps for data/kafka/spark components
└── docs/
    └── Jimmy_Group_Project_Report.pdf/.docx   # Full project report (deliverable #2)
```

## How to Run End-to-End (with real Hadoop/Kafka/Spark/MySQL installed)

1. **Generate the dataset** (>= 1GB for submission):
   ```bash
   cd data
   python data_generator.py --target-gb 1.0 --out ecommerce_orders.csv
   ```

2. **Upload to HDFS:**
   ```bash
   cd ../hdfs
   ./hdfs_setup.sh
   ```

3. **Train the MLlib model** (reads from HDFS, saves model to HDFS):
   ```bash
   cd ../spark
   spark-submit train_model.py \
       --input hdfs:///user/jimmy_group/ecommerce_project/raw/ecommerce_orders.csv \
       --model-out hdfs:///user/jimmy_group/ecommerce_project/models/fraud_rf_model
   ```

4. **Create the Kafka topic:**
   ```bash
   cd ../kafka
   ./create_topic.sh
   ```

5. **Start the Kafka producer** (in one terminal — simulates real-time order arrivals):
   ```bash
   python kafka_producer.py --source hdfs \
       --path /user/jimmy_group/ecommerce_project/raw/ecommerce_orders.csv --rate 20
   ```

6. **Create the MySQL/RDS database and table** (or let Spark JDBC auto-create it on first
   write, depending on your MySQL permissions), then start the streaming consumer
   (in a second terminal):
   ```bash
   cd ../spark
   spark-submit \
     --packages org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.0,mysql:mysql-connector-java:8.0.33 \
     streaming_consumer.py \
     --model hdfs:///user/jimmy_group/ecommerce_project/models/fraud_rf_model \
     --checkpoint hdfs:///user/jimmy_group/ecommerce_project/checkpoints \
     --db-host <your-rds-endpoint-or-localhost> \
     --db-name jimmy_ecommerce --db-user jimmy_user --db-password <password>
   ```

7. **Run the Django dashboard** (in a third terminal), pointed at the SAME MySQL/RDS
   database:
   ```bash
   cd ../django_dashboard
   export DB_ENGINE=mysql
   export DB_HOST=<your-rds-endpoint-or-localhost>
   export DB_NAME=jimmy_ecommerce
   export DB_USER=jimmy_user
   export DB_PASSWORD=<password>
   pip install -r requirements.txt
   python manage.py migrate
   python manage.py runserver 0.0.0.0:8000
   ```
   Visit **http://localhost:8000/** — the dashboard will show live predictions as the
   streaming consumer writes new scored orders.

## How to Run the Dashboard Locally for a Quick Demo (no Hadoop/Kafka/Spark needed)

Since setting up the full Hadoop/Kafka/Spark/MySQL stack takes time, the dashboard also
ships with a **seed-data loader** so you can see it working immediately with realistic,
model-scored data (produced by actually running `train_model.py` and applying it to a
sample of orders):

```bash
cd django_dashboard
pip install -r requirements.txt
python manage.py migrate
python manage.py load_seed_data
python manage.py runserver
```
Visit **http://localhost:8000/** — you'll see the same dashboard, populated with 5,000
real model predictions.

## Key Design Decisions

- **Why Random Forest for fraud detection?** It handles a mix of numeric and categorical
  features well, is robust to outliers, and provides interpretable feature importances —
  useful for explaining flagged orders to a fraud-review team.
- **Why the model is embedded inside a Spark `Pipeline`:** bundling feature engineering
  (indexing, one-hot encoding, assembling) together with the classifier into one
  `PipelineModel` guarantees the *exact* same transformations are applied at both training
  time and streaming-inference time, eliminating train/serve skew.
- **Why `foreachBatch` + JDBC for the sink:** Spark Structured Streaming does not have a
  native MySQL sink, so `foreachBatch` is the standard, documented pattern for writing
  streaming results to any JDBC-compatible database.
- **Why the Django app supports both SQLite and MySQL:** SQLite makes local development
  and grading trivial (zero external setup), while a one-line environment variable switch
  (`DB_ENGINE=mysql`) points it at the exact same production MySQL/AWS RDS database that
  the Spark streaming job writes to — no code changes required.

## Notes on This Submission

The full pipeline's code (data generation, HDFS scripts, Kafka producer, MLlib training,
Structured Streaming consumer, and the Django dashboard) has all been written and, where
possible without a live Hadoop/Kafka/AWS RDS cluster, **actually executed and verified**:

- `train_model.py` was run against a real 300,000-row generated dataset with real PySpark
  MLlib, achieving AUC-ROC = 0.7605.
- The streaming scoring logic (identical code path used in `streaming_consumer.py`) was
  validated using a file-based Structured Streaming source as a stand-in for Kafka,
  confirming the trained model correctly loads and scores streaming records.
- The Django dashboard was run locally, migrations applied, seed data (5,000 real model
  predictions) loaded, and both the main dashboard page and the live JSON API endpoint
  were confirmed working (HTTP 200, correct data).

See `docs/Jimmy_Group_Project_Report.pdf` for the full write-up, including system
architecture, technology versions, dependencies, and findings.

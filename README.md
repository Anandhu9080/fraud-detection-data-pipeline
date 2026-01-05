fraud_project/
│
├── bronze/  # creates during run
│                                                                      
├── silver/   # creates during run
│
├── gold/    # creates during run
│
├── checkpoints/  # creates during run
│   └── streaming/
│
├── config/
│   └── config.yaml 
│
├── data/
│   ├── daily/
│   │   └── synthetic_fraud_data_day1.csv  # load this file 
│   └── stream_input/
│       └── synthetic_fraud_data_day1.csv   # load this file 
│
├── logs/      # creates during run
│   └── app.log 
│
├── metadata/                                 
│   └── last_processed.json
│
│
├── src/
│   ├── analytics/
│   │   └── sql_queries.py  - Running Queries based on gold layer
│   │
│   ├── core/
│   │   ├── __init__.py
│   │   ├── config_loader.py
│   │   ├── metadata_manager.py
│   │   ├── spark_builder.py
│   │   └── transformer.py
│   │
│   ├── etl/
│   │   ├── __init__.py
│   │   ├── bronze_etl.py
│   │   ├── gold_etl.py 
│   │   ├── silver_etl.py
│   │   └── streaming_etl.py
│   │
│   └── exploration.py  - Initial  exploring file  
│
├── unit_tests/
│   ├── pytest.ini
│   └── test_transformer.py - pytest running file 
│
├── README.md
├── run_batch_etl.py     - Batch running file
└── run_streaming_etl.py  - stream running file 

Requirements / pip list

delta-spark               4.0.0
hdfs                      2.7.3
pyspark                   4.0.1
pytest                    9.0.1
python-json-logger        4.0.0


**Environment Note**

**A dedicated virtual environment was not created during the initial development of this project.
The focus was on implementing and validating the full ETL pipeline end-to-end using the 
system Python environment. However, all dependencies can be isolated into a virtual environment
(venv) at any time, and a requirements.txt file can be generated for reproducibility if needed.**



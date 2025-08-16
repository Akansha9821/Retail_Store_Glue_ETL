## Extract transform and load data visually with Glue + RDS + S3

### Retail Store Glue ETL Requirement
<p>
Company XYZ is a mid-sized retail store chain selling a variety of products including electronics, clothing, home goods, beauty products, and sports equipment. They operate in multiple cities across the country and have recently introduced several new products in their electronics and sports categories.

Initial sales reports show that while these new products are performing well in some cities, other locations are lagging behind expectations. Market feedback suggests that the underperforming cities may simply be unaware of the new product offerings.

To boost awareness, the marketing team wants to launch a targeted promotion campaign in these underperforming cities. However:
<ol>
  <li>The marketing dataset must not contain any customer PII (names, emails, etc.) to comply with data privacy policies.</li>
  <li>The dataset should clearly show sales performance by product category and city, highlighting locations with sales below a certain threshold.</li>
</ol>

The marketing team needs this dataset quickly and doesn’t have the resources to write complex code or manage servers. They have requested the data engineering team to set up an AWS Glue ETL job to automate the process.
  
</p>

## Actions
<p>As a data engineer at Company XYZ, you are tasked to:</p>

#### Extract

<p>Pull product, sales, and customer data from the three source CSV files stored in S3:</p>
<ol>
  <li>products.csv</li>
  <li>sales.csv</li>
  <li>customers.csv</li>
</ol>


#### Transform

<p>Join the datasets so each sales record contains:</p>
<ol>
  <li>Product category</li>
   <li>City</li>
   <li>Quantity sold</li>
   <li>Total sales amount</li>
</ol>

<p>
Aggregate sales performance by product category and city.

Filter to identify cities where the total sales amount for electronics and sports categories is below a defined threshold (e.g., $5000).

Redact all customer PII (FirstName, LastName, Email). Only keep CustomerID and City.
</p>

#### Load

<p>Store the transformed dataset in Parquet format in a separate S3 bucket/prefix for downstream analytics.</p>

<p>Register the dataset in AWS Glue Data Catalog so it can be queried directly using Amazon Athena.</p>


## Business Outcome
<p>The resulting dataset will be used by the marketing team to:</p>

<ul>
  <li>Identify underperforming cities for targeted promotions.</li>
  <li>Focus on specific product categories needing awareness boosts.</li>
  <li>Maintain compliance by ensuring no customer PII is shared.</li>
</ul>

## Data Model
<p>The data model provided from the sales MySQL database is provided here:</p>
<img width="1588" height="718" alt="image" src="https://github.com/user-attachments/assets/138d64e2-331e-4371-9bc2-4c60a877f844" />

## Architecture Diagram
<img width="1890" height="912" alt="image" src="https://github.com/user-attachments/assets/783881cd-5bc4-4768-a5f3-16c520571507" />

## PIPELINE REPO
retail-data-pipeline/
│
├── config/
│   └── data.yml                 # DB & table config (RDS details, file paths, etc.)
│
├── db_conn/
│   ├── conn.py                   # Connect to RDS
│   ├── create_table.py           # Create RDS tables (customers, products, sales)
│   ├── insert_data.py            # Insert data into tables (from local CSV)
│   └── show_tables.py            # Show tables & schema in RDS
│
├── data/
│   ├── customers.csv             # Local raw data (customers)
│   ├── products.csv              # Local raw data (products)
│   └── sales.csv                 # Local raw data (sales)
│
├── main/
│   ├── create_crawler_and_job.py # Creates Glue crawler + ETL job
│   ├── glue_etl_script.py        # Glue PySpark script for ETL transform
│   └── README.md                 # Docs about running Glue jobs
│
├── .gitignore
├── requirements.txt              # Python dependencies (PyMySQL, boto3, pandas, pyyaml, etc.)
└── README.md                     # Project overview, setup steps











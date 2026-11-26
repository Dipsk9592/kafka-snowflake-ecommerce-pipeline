# Kafka–Snowflake E-Commerce Analytics Pipeline

## Project Overview

This project demonstrates an end-to-end data engineering pipeline that processes simulated e-commerce orders using Apache Kafka, Python, and Snowflake, with Tableau used for sales analytics and visualization.

The project covers event generation, message consumption, cloud data storage, SQL verification, and business intelligence reporting.

## Architecture

```text
Python Producer
      ↓
Apache Kafka (ecommerce_orders)
      ↓
Python Consumer
      ↓
Snowflake (KAFKA_DEMO.REALTIME.ORDERS)
      ↓
CSV Export
      ↓
Tableau Analytics Dashboard
```

**Note:** Tableau currently uses a CSV export from Snowflake rather than a direct live connection. The dashboard represents a snapshot of the processed orders.

## Technologies Used

- **Python** — Data generation and Kafka integration
- **Apache Kafka** — Event streaming using Docker
- **Snowflake** — Cloud data warehouse
- **SQL** — Data storage and verification
- **Tableau Desktop** — Interactive data visualization
- **Docker** — Running the Kafka broker

## Project Implementation

1. Created a Kafka topic named `ecommerce_orders`.
2. Developed a Python producer to generate simulated e-commerce orders.
3. Developed a Python consumer to read Kafka messages.
4. Connected Python to Snowflake using key-pair authentication.
5. Inserted order records into the Snowflake `ORDERS` table.
6. Verified successful ingestion using SQL queries and Kafka consumer offsets.
7. Exported the Snowflake data to CSV and imported it into Tableau.
8. Built an e-commerce analytics dashboard.

## Dashboard Visualizations

The Tableau dashboard includes:

- Total Revenue KPI
- Total Orders KPI
- Sales by City — Bar Chart
- Product Sales — Pie Chart
- Payment Trends — Donut Chart
- Orders Detail Table

## Results

The demonstration successfully processed and stored **10 simulated e-commerce orders** in Snowflake.

Kafka consumer verification showed **zero consumer lag** after processing the available messages.

The Tableau dashboard provides insights into sales performance, product distribution, payment methods, and customer orders.

## Project Files

- `producer.py` — Generates and publishes simulated orders to Kafka.
- `consumer_snowflake.py` — Consumes Kafka messages and inserts records into Snowflake.
- `test_snowflake_connection.py` — Tests Snowflake connectivity.
- `requirements.txt` — Python dependencies.
- `.gitignore` — Excludes sensitive and unnecessary local files.
- Tableau workbook — Dashboard and visualizations.

## Security

Snowflake authentication uses an encrypted private key stored locally. Private keys and passphrases are not intended to be included in this repository.

## Future Improvements

- Establish a direct Tableau–Snowflake connection.
- Support automatic dashboard refreshes.
- Improve pipeline resilience and duplicate handling.
- Extend the demonstration with additional streaming data.

## Conclusion

This project demonstrates practical experience integrating event streaming, Python-based data processing, cloud data warehousing, and business intelligence tools into a working data engineering pipeline.

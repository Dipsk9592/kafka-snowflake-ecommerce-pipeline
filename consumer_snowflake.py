
# Read order messages from our Kafka topic.
from kafka import KafkaConsumer

# Connect to Snowflake and insert the orders.
import snowflake.connector

# Convert Kafka JSON messages into Python dictionaries.
import json

# Locate our existing Snowflake private key.
from pathlib import Path

# Ask for the PEM passphrase securely.
from getpass import getpass

# Unlock the existing encrypted private key.
from cryptography.hazmat.primitives import serialization

# Connect to the Kafka topic containing our e-commerce orders.
consumer = KafkaConsumer(
    "ecommerce_orders",
    bootstrap_servers="127.0.0.1:9092",

    # Convert incoming JSON messages into Python dictionaries.
    value_deserializer=lambda message: json.loads(
        message.decode("utf-8")
    ),

    # Identify this consumer group.
    group_id="snowflake_orders_group",

    # Read existing messages if this group has no saved offset.
    auto_offset_reset="earliest",

    # We will confirm offsets after successful Snowflake inserts.
    enable_auto_commit=False
)

# Locate the existing encrypted private key from Mini Project 2.
key_path = (
    Path.home()
    / ".snowflake"
    / "keys"
    / "snowflake_dbt_key_new.p8"
)

# Request the PEM passphrase without displaying it.
passphrase = getpass("Enter your PEM passphrase: ")

# Unlock the existing private key.
private_key = serialization.load_pem_private_key(
    key_path.read_bytes(),
    password=passphrase.encode("utf-8")
)

# Convert the private key into the format Snowflake expects.
private_key_bytes = private_key.private_bytes(
    encoding=serialization.Encoding.DER,
    format=serialization.PrivateFormat.PKCS8,
    encryption_algorithm=serialization.NoEncryption()
)

# Connect to Snowflake using our previously tested settings.
connection = snowflake.connector.connect(
    account="UHNXYZD-FI27743",
    user="DIPESHKUMAR9592@GMAIL.COM",
    private_key=private_key_bytes,
    warehouse="SNOWFLAKE_LEARNING_WH",
    database="KAFKA_DEMO",
    schema="REALTIME"
)

print("Successfully connected to Snowflake!")

# Create a cursor to execute SQL commands in Snowflake.
cursor = connection.cursor()

print("Waiting for Kafka orders...")

try:
    # Read incoming orders from the Kafka topic.
    for message in consumer:
        order = message.value

        # Insert the order into the Snowflake ORDERS table.
        cursor.execute(
            """
            INSERT INTO ORDERS (
                order_id,
                customer_name,
                city,
                product,
                amount,
                payment_mode,
                order_time
            )
            VALUES (%s, %s, %s, %s, %s, %s, %s)
            """,
            (
                order["order_id"],
                order["customer_name"],
                order["city"],
                order["product"],
                order["amount"],
                order["payment_mode"],
                order["order_time"]
            )
        )

        # Confirm the insert before advancing the Kafka offset.
        connection.commit()
        consumer.commit()

        print("Inserted order:", order["order_id"])

except KeyboardInterrupt:
    # Allow the consumer to stop when Ctrl+C is pressed.
    print("\nConsumer stopped by user.")

finally:
    # Release database and Kafka resources.
    cursor.close()
    connection.close()
    consumer.close()

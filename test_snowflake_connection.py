
from pathlib import Path
from getpass import getpass

import snowflake.connector
from cryptography.hazmat.primitives import serialization

# Locate the existing private key from Mini Project 2.
key_path = (
    Path.home()
    / ".snowflake"
    / "keys"
    / "snowflake_dbt_key_new.p8"
)

# Ask for the PEM passphrase without displaying it.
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

connection = None

try:
    # Connect using key-pair authentication, not a password.
    connection = snowflake.connector.connect(
        account="UHNXYZD-FI27743",
        user="dipeshkumar9592@gmail.com",
        private_key=private_key_bytes,
        warehouse="SNOWFLAKE_LEARNING_WH",
        database="KAFKA_DEMO",
        schema="REALTIME"
    )

    # Run a simple query to verify the connection.
    cursor = connection.cursor()
    try:
        cursor.execute("SELECT CURRENT_USER(), CURRENT_DATABASE()")
        result = cursor.fetchone()

        print("SUCCESS: Connected to Snowflake!")
        print("Username:", result[0])
        print("Database:", result[1])
    finally:
        cursor.close()

except Exception as error:
    print("FAILED: Snowflake connection test.")
    print("Error type:", type(error).__name__)
    print("Error details:", error)

finally:
    # Close the connection after testing.
    if connection is not None:
        connection.close()

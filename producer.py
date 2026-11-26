
from kafka import KafkaProducer
from faker import Faker
import json
import random
import time
from datetime import datetime

# Create a Faker object to generate sample customer names.
fake = Faker()

# Connect to Kafka and convert Python dictionaries into JSON messages.
producer = KafkaProducer(
    bootstrap_servers='127.0.0.1:9092',
    value_serializer=lambda v: json.dumps(v).encode('utf-8')
)

# Sample values for our simulated e-commerce orders.
products = ['Laptop', 'Phone', 'Tablet', 'Headphones']
cities = ['Mumbai', 'Delhi', 'Bangalore', 'Pune']
payments = ['UPI', 'Card', 'Cash']

# Start numbering orders from 1.
order_id = 1

# Keep generating new orders until we stop the program.
while True:

    # Create one order with random customer and purchase details.
    order = {
        "order_id": order_id,
        "customer_name": fake.name(),
        "city": random.choice(cities),
        "product": random.choice(products),
        "amount": round(random.uniform(500, 80000), 2),
        "payment_mode": random.choice(payments),
        "order_time": str(datetime.now())
    }

    # Send this order to the ecommerce_orders Kafka topic.
    producer.send('ecommerce_orders', value=order)

    # Display the generated order in the terminal.
    print("Sent:", order)

    # Increase the order ID for the next order.
    order_id += 1

    # Wait two seconds before generating another order.
    time.sleep(2)

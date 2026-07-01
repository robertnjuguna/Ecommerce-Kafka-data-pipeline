from kafka import KafkaProducer
from faker import Faker
import json
import time
import random


# Initializing Faker to generate realistic data
fake = Faker()

# 1. Connecting to the local kafka Broker

producer = KafkaProducer(
    bootstrap_servers=['localhost:9092'],

    # converting python dictionary data into bytes before sending(both key and values)
    
    value_serializer=lambda v: json.dumps(v).encode('utf-8'),
    key_serializer=lambda k: str(k).encode('utf-8')
)

topic_name = 'store-orders'
print(f"producer started. Sending fake data to topic: '{topic_name}'...")

try:
    while True:
        #2. Generate a fake ecomerce order
        user_id = random.randint(1000, 1050)
        order_data = {
            "order_id": fake.uuid4()[:8],
            "customer_name": fake.name(),
            "item": random.choice(["Laptop", "Phone", "Headphones", "Keyboard"]),
            "price": round(random.uniform(15.0, 1200.0), 2),
            "time_stamp": fake.date_time_this_month().isoformat()
        }

        # Send data with a Key,(where the Key determines the partition)

        producer.send(topic_name, key=user_id, value=order_data)

        print(f"Sent Order for User {user_id}: {order_data['item']} (${order_data['price']})")
        
        # waiting 2 seconds before sending the next order

        time.sleep(2)

except KeyboardInterrupt:
    print("stopping Producer...")
finally:
    producer.close()



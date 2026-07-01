from kafka import KafkaConsumer
import json

topic_name = 'store-orders'

consumer = KafkaConsumer(
    topic_name,
    bootstrap_servers=['localhost:9092'],
    value_deserializer=lambda x: json.loads(x.decode('utf-8')),
    key_deserializer=lambda x: x.decode('utf-8') if x else None,

    # Assign this script to a consumer group
    group_id='order-processing-group-v8',

    # start reading from the earliest available message
    auto_offset_reset='earliest'
)

print(f"Consumer started. Listening for live orders on '{topic_name}'...")
print("Waiting for data...")

try:
    for message in consumer:
        order = message.value
        partition = message.partition
        offset = message.offset
        user_key = message.key

        # 3. Process the incoming message
        print(f"\n [Partition {partition}][Offset {offset}] Processing Order!")
        print(f"   Customer: {order['customer_name']} (User ID: {user_key})")
        print(f"   Item:     {order['item']} for ${order['price']}")

except KeyboardInterrupt:
    print("Stopping Consumer...")
finally:
    consumer.close()


import json
import random
import time
from datetime import datetime
from faker import Faker
from kafka import KafkaProducer

fake = Faker('en_IN')

producer = KafkaProducer(bootstrap_servers=['localhost:9092'],
                         value_serializer=lambda x: json.dumps(x).encode('utf-8'),
                         acks='all',
                         retries=3)
MERCHANTS = [
    'Amazon', 'Flipkart', 'Swiggy', 'Zomato', 'Myntra',
    'BookMyShow', 'MakeMyTrip', 'PhonePe', 'Paytm', 'IRCTC'
]
DEVICES = ['mobile_android', 'mobile_ios', 'desktop_windows', 'desktop_mac', 'tablet']
CATEGORIES = ['food', 'travel', 'shopping', 'entertainment', 'utilities']

USER_POOL = [f"USER_{i}" for i in range(1000, 1200)]
DEVICE_POOL = {user: f"DEV_{random.randint(100, 999)}" for user in USER_POOL}

def generate_transaction(user_id):
    return {
        "transaction_id": fake.uuid4(),
        "user_id": user_id,
        "timestamp": datetime.utcnow().isoformat(),
        "amount": round(random.expovariate(1 / 800), 2),
        "merchant": random.choice(MERCHANTS),
        "merchant_category": random.choice(CATEGORIES),
        "device_id": DEVICE_POOL[user_id],
        "device_type": random.choice(DEVICES),
        "location_lat": round(random.uniform(8.0, 35.0), 6),
        "location_lon": round(random.uniform(68.0, 97.0), 6),
        "ip_address": fake.ipv4(),
        "card_last4": str(random.randint(1000, 9999)),
        "is_new_merchant": False,
        "txn_count_last_hour": random.randint(1, 5)
    }

def inject_fraud(txn):
    pattern = random.choice(['high_amount', 'new_device', 'velocity', 'location_jump'])
    if pattern == 'high_amount':
        txn['amount'] = round(random.uniform(45000, 150000), 2)
        txn['fraud_pattern'] = 'high_amount'
    elif pattern == 'new_device':
        txn['device_id'] = f"DEV_UNKNOWN_{random.randint(9000, 9999)}"
        txn['is_new_merchant'] = True
        txn['fraud_pattern'] = 'new_device'
    elif pattern == 'velocity':
        txn['txn_count_last_hour'] = random.randint(25, 50)
        txn['fraud_pattern'] = 'velocity'
    elif pattern == 'location_jump':
        txn['location_lat'] = round(random.uniform(-90, 90), 6)
        txn['location_lon'] = round(random.uniform(-180, 180), 6)
        txn['fraud_pattern'] = 'location_jump'
    return txn

def run(rate_per_second=50):
    print(f"Starting — {rate_per_second} transactions/sec")
    count = 0
    fraud_count = 0

    while True:
        user_id = random.choice(USER_POOL)
        txn = generate_transaction(user_id)

        # 5% chance of fraud
        if random.random() < 0.05:
            txn = inject_fraud(txn)
            fraud_count += 1

        # 1% chance of malformed event for DLQ
        if random.random() < 0.01:
            del txn['amount']

        try:
            if 'amount' not in txn:
                raise ValueError("Missing field: amount")
            producer.send('raw-transactions', value=txn)
            count += 1
        except Exception as e:
            producer.send('dead-letter-queue', value={
                "original_event": txn,
                "error": str(e),
                "timestamp": datetime.utcnow().isoformat()
            })

        if count % 500 == 0 and count > 0:
            print(f"Sent: {count} | Fraud injected: {fraud_count} | DLQ events: {count - fraud_count}")

        time.sleep(1 / rate_per_second)

if __name__ == "__main__":
    run(rate_per_second=50)
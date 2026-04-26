from kafka import KafkaProducer
import time
import json
import pandas as pd

BROKER_IP = '10.128.0.5:9092'
TOPIC = 'gec_stream'

producer = KafkaProducer(
    bootstrap_servers=[BROKER_IP],
    value_serializer=lambda x: json.dumps(x).encode('utf-8')
)

df = pd.read_csv('input_prod1.csv')
count = 0

for i in range(0, 1000, 10):
    batch = df.iloc[i:i+10].to_dict(orient='records')
    for record in batch:
        record['source'] = 'VM_Producer'
        producer.send(TOPIC, value=record)
    
    count += 10
    print(f"VM Producer: Sent {count}/1000 records")
    producer.flush()
    time.sleep(10)

print("VM Producer finished.")

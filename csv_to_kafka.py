import csv
import json
import time
from kafka import KafkaProducer
from kafka.errors import KafkaError
import sys

def load_csv_to_kafka(csv_file_path, kafka_bootstrap_servers, topic_name, batch_size=1000):
    producer = KafkaProducer(
        bootstrap_servers=kafka_bootstrap_servers,
        value_serializer=lambda v: json.dumps(v).encode('utf-8'),
        acks='all',
        retries=3,
        batch_size=32768,
        linger_ms=10
    )
    
    try:
        with open(csv_file_path, 'r', encoding='utf-8') as csvfile:
            reader = csv.DictReader(csvfile)
            batch = []
            row_count = 0
            
            for row in reader:
                batch.append(row)
                row_count += 1
                
                if len(batch) >= batch_size:
                    for record in batch:
                        future = producer.send(topic_name, value=record)
                        try:
                            future.get(timeout=10)
                        except KafkaError as e:
                            print(f"Error sending message: {e}")
                            sys.exit(1)
                    
                    print(f"Sent {len(batch)} records. Total: {row_count}")
                    batch = []
            
            if batch:
                for record in batch:
                    future = producer.send(topic_name, value=record)
                    try:
                        future.get(timeout=10)
                    except KafkaError as e:
                        print(f"Error sending message: {e}")
                        sys.exit(1)
                print(f"Sent {len(batch)} records. Total: {row_count}")
            
            producer.flush()
            print(f"Successfully loaded {row_count} records to Kafka topic '{topic_name}'")
    
    except FileNotFoundError:
        print(f"Error: File {csv_file_path} not found")
        sys.exit(1)
    except Exception as e:
        print(f"Error: {e}")
        sys.exit(1)
    finally:
        producer.close()

if __name__ == "__main__":
    import os
    
    csv_file = os.getenv('CSV_FILE', '/data/train.csv')
    kafka_servers = os.getenv('KAFKA_BOOTSTRAP_SERVERS', 'kafka:29092')
    topic = os.getenv('KAFKA_TOPIC', 'transactions')
    
    print(f"Loading CSV file: {csv_file}")
    print(f"Kafka servers: {kafka_servers}")
    print(f"Topic: {topic}")
    
    load_csv_to_kafka(csv_file, kafka_servers, topic)


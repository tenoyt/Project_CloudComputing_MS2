import os
import glob
from google.cloud import pubsub_v1
from concurrent.futures import TimeoutError
import json

# Set credentials
for file in glob.glob('*.json'):
    os.environ['GOOGLE_APPLICATION_CREDENTIALS'] = file
    print(f"Using credentials: {file}")

# Configuration
project_id = "ivory-scion-486423-a3"
subscription_id = "csvDataStorage-sub"

# Create subscriber
subscriber = pubsub_v1.SubscriberClient()
subscription_path = subscriber.subscription_path(project_id, subscription_id)

message_count = 0

def callback(message):
    global message_count
    message_count += 1
    
    print("=" * 60)
    print(f"Message #{message_count}")
    print("=" * 60)
    
    # Deserialize
    try:
        message_str = message.data.decode('utf-8')
        record = json.loads(message_str)
        
        # Print values in a formatted way
        print(f"Time: {record.get('time')}")
        print(f"Profile: {record.get('profileName')}")
        print(f"Temperature: {record.get('temperature')}")
        print(f"Humidity: {record.get('humidity')}")
        print(f"Pressure: {record.get('pressure')}")
        
    except Exception as e:
        print(f"Error processing message: {e}")
        print(f"Raw data: {message.data}")
    
    print("=" * 60)
    print()
    
    # Acknowledge
    message.ack()

print(f"Listening on: {subscription_path}")
print("Press Ctrl+C to stop.\n")

streaming_pull_future = subscriber.subscribe(subscription_path, callback=callback)

try:
    streaming_pull_future.result()
except KeyboardInterrupt:
    streaming_pull_future.cancel()
    print(f"\nStopped. Total messages received: {message_count}")

import os
import glob
import json
import csv
from google.cloud import pubsub_v1

# Set credentials - finds JSON file in current directory
for file in glob.glob('*.json'):
    os.environ['GOOGLE_APPLICATION_CREDENTIALS'] = file
    print(f"Using credentials: {file}")

# Configuration
project_id = "ivory-scion-486423-a3"
topic_id = "csvDataStorage"

# Create publisher
publisher = pubsub_v1.PublisherClient()
topic_path = publisher.topic_path(project_id, topic_id)

print(f"Publishing to topic: {topic_path}\n")

# Read CSV and publish
csv_file = "Labels.csv"

try:
    with open(csv_file, 'r') as file:
        csv_reader = csv.DictReader(file)
        
        record_count = 0
        success_count = 0
        error_count = 0
        
        for row in csv_reader:
            # Convert row to dictionary
            record = dict(row)
            
            # Handle empty values - convert to None for JSON
            for key in record:
                if record[key] == '':
                    record[key] = None
            
            # Convert numeric strings to proper numbers
            try:
                if record['time']:
                    record['time'] = float(record['time'])
                if record['temperature']:
                    record['temperature'] = float(record['temperature'])
                if record['humidity']:
                    record['humidity'] = float(record['humidity'])
                if record['pressure']:
                    record['pressure'] = float(record['pressure'])
            except (ValueError, TypeError) as e:
                print(f"Warning: Could not convert values in record {record_count + 1}: {e}")
            
            # Serialize to JSON
            message_json = json.dumps(record)
            message_bytes = message_json.encode('utf-8')
            
            # Publish
            try:
                future = publisher.publish(topic_path, data=message_bytes)
                result = future.result(timeout=10)  # Wait up to 10 seconds
                success_count += 1
                print(f"✓ Published record {success_count}: {record['profileName']} at time {record['time']}")
            except Exception as e:
                error_count += 1
                print(f"✗ Error publishing record {record_count + 1}: {e}")
                print(f"  Record data: {record}")
            
            record_count += 1

    print(f"\n{'='*50}")
    print(f"Summary:")
    print(f"Total records read: {record_count}")
    print(f"Successfully published: {success_count}")
    print(f"Errors: {error_count}")
    print(f"{'='*50}")

except FileNotFoundError:
    print(f"Error: {csv_file} not found in current directory")
    print("Please make sure Labels.csv is in the same folder as this script")
except Exception as e:
    print(f"Unexpected error: {e}")

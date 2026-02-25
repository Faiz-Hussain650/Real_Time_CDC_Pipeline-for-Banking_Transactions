import time
import random
import uuid
from faker import Faker
import psycopg2
import os

fake = Faker()

DB_HOST = os.getenv("DB_HOST", "localhost")
DB_PORT = os.getenv("DB_PORT", "5432")
DB_NAME = os.getenv("DB_NAME", "bank")
DB_USER = os.getenv("DB_USER", "postgres")
DB_PASS = os.getenv("DB_PASSWORD", "postgres")

def get_connection():
    while True:
        try:
            conn = psycopg2.connect(
                host=DB_HOST,
                port=DB_PORT,
                dbname=DB_NAME,
                user=DB_USER,
                password=DB_PASS
            )
            return conn
        except Exception as e:
            print(f"Waiting for database... {e}")
            time.sleep(5)

def generate_transaction():
    amount = round(random.uniform(1.0, 5000.0), 2)
    # inject 5% anomalies (> 10000)
    if random.random() < 0.05: 
        amount = round(random.uniform(10000.0, 50000.0), 2)
        
    return {
        "transaction_id": str(uuid.uuid4()),
        "card_id": fake.credit_card_number(),
        "user_id": str(random.randint(1000, 9999)),
        "amount": amount,
        "merchant_id": fake.company()[:50],  # Truncate to match VARCHAR(50)
        "location": fake.city()[:100]
    }

def main():
    conn = get_connection()
    conn.autocommit = True
    cursor = conn.cursor()
    
    print("Starting transaction generation...")
    try:
        while True:
            tx = generate_transaction()
            cursor.execute("""
                INSERT INTO transactions (transaction_id, card_id, user_id, amount, merchant_id, location)
                VALUES (%s, %s, %s, %s, %s, %s)
            """, (tx["transaction_id"], tx["card_id"], tx["user_id"], tx["amount"], tx["merchant_id"], tx["location"]))
            
            print(f"Inserted TX: {tx['transaction_id']} | Amount: ${tx['amount']}")
            time.sleep(random.uniform(0.5, 2.0))
            
    except KeyboardInterrupt:
        print("Stopping generator...")
    except Exception as e:
        print(f"Error: {e}")
    finally:
        cursor.close()
        conn.close()

if __name__ == "__main__":
    main()

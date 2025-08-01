

# test_all_connections.py
import psycopg2
import mysql.connector
from pymongo import MongoClient

print("Testing all database connections...\n")

# PostgreSQL
try:
    pg_conn = psycopg2.connect(
        host="localhost",
        database="trivium_it_data",  # or "postgres" to test
        user="postgres",
        password="harish9@HY",
        port=5432
    )
    print("✅ PostgreSQL connected successfully!")
    pg_conn.close()
except Exception as e:
    print(f"❌ PostgreSQL failed: {e}")

# MySQL
try:
    mysql_conn = mysql.connector.connect(
        host="localhost",
        user="root",
        password="harish9@HY",
        port=3306
    )
    print("✅ MySQL connected successfully!")
    mysql_conn.close()
except Exception as e:
    print(f"❌ MySQL failed: {e}")

# MongoDB
try:
    mongo_client = MongoClient('localhost', 27017)
    mongo_client.server_info()  # Force connection
    print("✅ MongoDB connected successfully!")
    mongo_client.close()
except Exception as e:
    print(f"❌ MongoDB failed: {e}")
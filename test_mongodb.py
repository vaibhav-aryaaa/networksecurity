"""Quick check that the MongoDB connection string in .env works.

Usage: python test_mongodb.py
"""
import os

import certifi
from dotenv import load_dotenv
from pymongo.mongo_client import MongoClient

load_dotenv()

uri = os.getenv("MONGO_DB_URL")
if not uri:
    raise SystemExit("MONGO_DB_URL is not set. Copy .env.example to .env and fill it in.")

client = MongoClient(uri, tlsCAFile=certifi.where())

try:
    client.admin.command("ping")
    print("Pinged your deployment. You successfully connected to MongoDB!")
except Exception as e:
    print(e)

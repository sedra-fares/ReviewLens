import os
from functools import lru_cache
from pathlib import Path

from dotenv import load_dotenv

# Explicitly load the .env file from the ReviewLens project root
PROJECT_ROOT = Path(__file__).resolve().parent.parent
ENV_FILE = PROJECT_ROOT / ".env"

load_dotenv(dotenv_path=ENV_FILE, override=True)

import streamlit as st
from pymongo import MongoClient
from pymongo.collection import Collection
from pymongo.database import Database

DEFAULT_DATABASE_NAME = "reviewlens"

def _get_mongo_uri() -> str:
    """
    Retrieve MongoDB URI from Streamlit secrets or environment variables.
    """

    try:
        uri = st.secrets["MONGO_URI"]
        if uri:
            return uri
    except (KeyError, FileNotFoundError):
        pass

    uri = os.getenv("MONGODB_URI")

    if not uri:
        raise RuntimeError(
            "MongoDB URI is missing. "
            "Set MONGO_URI in .streamlit/secrets.toml "
            "or as an environment variable."
        )

    return uri


def _get_database_name() -> str:
    """
    Retrieve the database name from configuration.
    """

    try:
        database_name = st.secrets["MONGO_DATABASE"]
        if database_name:
            return database_name
    except (KeyError, FileNotFoundError):
        pass

    return os.getenv("MONGODB_DATABASE", DEFAULT_DATABASE_NAME)


@lru_cache(maxsize=1)
def get_mongo_client() -> MongoClient:
    """
    Create and cache the MongoDB client.
    """

    mongo_uri = _get_mongo_uri()

    client = MongoClient(
        mongo_uri,
        serverSelectionTimeoutMS=5000,
        connectTimeoutMS=5000,
        socketTimeoutMS=10000,
    )

    # Verify the connection.
    client.admin.command("ping")

    return client


def get_database() -> Database:
    """
    Return the configured MongoDB database.
    """

    client = get_mongo_client()
    database_name = _get_database_name()

    return client[database_name]


def get_reviews_collection() -> Collection:
    """
    Return the reviews collection.
    """

    database = get_database()
    return database["reviews"]


def get_feedback_collection() -> Collection:
    """
    Return the feedback collection.
    """

    database = get_database()
    return database["feedback"]


def get_review_windows_collection() -> Collection:
    """Return the production Spark event-time collection."""
    return get_mongo_client()[DEFAULT_DATABASE_NAME]["review_windows"]


def get_collection(collection_name: str) -> Collection:
    """
    Return a collection by its name.
    """

    if not collection_name or not isinstance(collection_name, str):
        raise ValueError("Collection name must be a non-empty string.")

    return get_database()[collection_name]


def check_mongodb_connection() -> bool:
    """
    Check whether MongoDB Atlas is reachable.
    """

    try:
        get_mongo_client().admin.command("ping")
        return True

    except Exception:
        return False


def get_collection_count(collection: Collection) -> int:
    """
    Return the number of documents in a collection.
    """

    return collection.count_documents({})

import requests
from datetime import datetime, timedelta
from google.cloud import storage, bigquery
from google.oauth2 import service_account
import os
from dotenv import load_dotenv
import logging
import json
import pandas as pd

load_dotenv()

gnews_api = os.getenv("NEWS_API_KEY")

log_filename = f"fetch_dump_{datetime.now().strftime('%Y%m%d_%H%M%S')}.log"

logging.basicConfig(
    level = logging.INFO,
    format = "%(asctime)s - %(levelname)s - %(message)s",
    handlers = [
        logging.FileHandler(log_filename),
        logging.StreamHandler()
    ]
)

logger = logging.getLogger(__name__)

def get_credentials():

    service_account_json = os.getenv("GCP_SERVICE_ACCOUNT_JSON")

    if not service_account_json:
        raise ValueError("GCP_SERVICE_ACCOUNT_JSON environment variable is not set")
    
    credentials = json.loads(service_account_json)
    credentials = service_account.Credentials.from_service_account_info(credentials)
    return credentials

def get_gcs_client():

    credentials = get_credentials()
    return storage.Client(credentials=credentials, project=credentials.project_id)

def get_bigquery_client():
    credentials = get_credentials()
    return bigquery.Client(credentials=credentials, project=credentials.project_id)

def upload_to_gcs(bucket_name, source_data, destination_blob_name):

    try:
        storage_client = get_gcs_client()
        bucket = storage_client.bucket(bucket_name)
        blob = bucket.blob(destination_blob_name)

        blob.upload_from_string(
            json.dumps(source_data, indent=4),
            content_type="application/json"
        )

        logger.info(f"Uploaded to GCS: {destination_blob_name}")
        return True
    except Exception as e:
        logger.error(f"Error uploading to GCS: {e}")
        return False

def upload_log_to_gcs(bucket_name, log_filename):

    try:
        storage_client = get_gcs_client()
        bucket = storage_client.bucket(bucket_name)
        blob = bucket.blob(f"logs/{log_filename}")

        blob.upload_from_filename(log_filename)
        logger.info(f"Uploaded log to GCS: {log_filename}")
        return True
    
    except Exception as e:
        logger.error(f"Error uploading log to GCS: {e}")
        return False

def get_all_raw_data_from_gcs(bucket_name, prefix="raw_data/"):
    """Read all JSON files from GCS raw_data folder"""
    try:
        storage_client = get_gcs_client()
        bucket = storage_client.bucket(bucket_name)
        blobs = bucket.list_blobs(prefix=prefix)
        
        all_articles = []
        file_count = 0
        
        for blob in blobs:
            if blob.name.endswith('.json'):
                logger.info(f"Reading file: {blob.name}")
                content = blob.download_as_text()
                data = json.loads(content)
                
                # Handle the structure: list of page responses
                for page_response in data:
                    if isinstance(page_response, dict) and 'articles' in page_response:
                        articles = page_response['articles']
                        total_articles_info = page_response.get('totalArticles', 0)
                        
                        logger.info(f"  Found {len(articles)} articles (total available: {total_articles_info})")
                        
                        for article in articles:
                            # Flatten nested source object
                            if 'source' in article and isinstance(article['source'], dict):
                                article['source_id'] = article['source'].get('id')
                                article['source_name'] = article['source'].get('name')
                                article['source_url'] = article['source'].get('url')
                                article['source_country'] = article['source'].get('country')
                                # Remove original nested source
                                del article['source']
                            
                            # Add metadata
                            article['_source_file'] = blob.name
                            article['_ingestion_timestamp'] = datetime.utcnow().isoformat()
                            all_articles.append(article)
                
                file_count += 1
        
        logger.info(f"Read {file_count} files with total {len(all_articles)} articles")
        return all_articles
    
    except Exception as e:
        logger.error(f"Error reading from GCS: {e}")
        return []

def articles_to_dataframe(articles):
    """Convert articles list to pandas DataFrame"""
    if not articles:
        logger.warning("No articles to convert")
        return pd.DataFrame()
    
    # Articles are already flattened in get_all_raw_data_from_gcs
    df = pd.DataFrame(articles)
    
    # Convert publishedAt to datetime
    if 'publishedAt' in df.columns:
        df['publishedAt'] = pd.to_datetime(df['publishedAt'])
    
    # Convert _ingestion_timestamp to datetime
    if '_ingestion_timestamp' in df.columns:
        df['_ingestion_timestamp'] = pd.to_datetime(df['_ingestion_timestamp'])
    
    logger.info(f"Created DataFrame with {len(df)} rows and {len(df.columns)} columns")
    logger.info(f"Columns: {list(df.columns)}")
    
    return df


def create_bigquery_table_if_not_exists(client, dataset_id, table_id, schema=None):
    """Create BigQuery table if it doesn't exist"""
    table_ref = f"{client.project}.{dataset_id}.{table_id}"
    
    try:
        client.get_table(table_ref)
        logger.info(f"Table {table_ref} already exists")
        return True
    except Exception:
        logger.info(f"Table {table_ref} does not exist. Creating...")
        
        # Define schema matching the GNews API structure
        if schema is None:
            schema = [
                bigquery.SchemaField("id", "STRING", mode="REQUIRED"),
                bigquery.SchemaField("title", "STRING"),
                bigquery.SchemaField("description", "STRING"),
                bigquery.SchemaField("content", "STRING"),
                bigquery.SchemaField("url", "STRING"),
                bigquery.SchemaField("image", "STRING"),
                bigquery.SchemaField("publishedAt", "TIMESTAMP"),
                bigquery.SchemaField("lang", "STRING"),
                bigquery.SchemaField("source_id", "STRING"),
                bigquery.SchemaField("source_name", "STRING"),
                bigquery.SchemaField("source_url", "STRING"),
                bigquery.SchemaField("source_country", "STRING"),
                bigquery.SchemaField("_source_file", "STRING"),
                bigquery.SchemaField("_ingestion_timestamp", "TIMESTAMP"),
            ]
        
        table = bigquery.Table(table_ref, schema=schema)
        table = client.create_table(table)
        logger.info(f"Created table {table_ref}")
        return True


def load_to_bigquery(df, dataset_id, table_id):
    """Load DataFrame to BigQuery with deduplication"""
    try:
        client = get_bigquery_client()
        
        # Create table if not exists
        create_bigquery_table_if_not_exists(client, dataset_id, table_id)
        
        table_ref = f"{client.project}.{dataset_id}.{table_id}"
        
        # Remove duplicates based on article id
        if 'id' in df.columns:
            original_count = len(df)
            df = df.drop_duplicates(subset=['id'], keep='first')
            dedup_count = original_count - len(df)
            if dedup_count > 0:
                logger.info(f"Removed {dedup_count} duplicate articles from DataFrame")
        
        if df.empty:
            logger.warning("No data to load after deduplication")
            return True
        
        # Configure load job
        job_config = bigquery.LoadJobConfig(
            write_disposition=bigquery.WriteDisposition.WRITE_APPEND,
            schema_update_options=[
                bigquery.SchemaUpdateOption.ALLOW_FIELD_ADDITION,
            ],
        )
        
        # Load DataFrame to BigQuery
        job = client.load_table_from_dataframe(df, table_ref, job_config=job_config)
        job.result()  # Wait for job to complete
        
        logger.info(f"✓ Loaded {len(df)} rows to {table_ref}")
        
        # Log table statistics
        table = client.get_table(table_ref)
        logger.info(f"Table now has {table.num_rows:,} total rows")
        
        return True
    
    except Exception as e:
        logger.error(f"Error loading to BigQuery: {e}", exc_info=True)
        return False

def fetch(
    q = "Artificial Intelligence",
    lang = "en",
    country = "US",
    max_results = 10,
    in_fields = "description,content",
    sort_by = "relevance"
):

    logger.info(f"Fetching data for query: {q}")
    logger.info(f"""
    Parameters:
    q: {q}
    lang: {lang}
    country: {country}
    max_results: {max_results}
    in: {in_fields}
    sort_by: {sort_by}
    """)

    all_data = []
    url = "https://gnews.io/api/v4/search"

    to_time = datetime.utcnow()
    from_time = to_time - timedelta(days=30)

    from_iso = from_time.isoformat() + "Z"
    to_iso = to_time.isoformat() + "Z"

    logger.info(f"Fetching data from {from_iso} to {to_iso}")

    total_articles = 0

    for page in range(1, 2):

        logger.info(f"Fetching page {page}")

        params = {
            "q": q,
            "lang": lang,
            "country": country,
            "max": max_results,
            "from": from_iso,
            "to": to_iso,
            "in": in_fields,
            "sort_by": sort_by,
            "page": page,
            "apikey": gnews_api
        }

        try:
            response = requests.get(url, params=params, timeout=10)

            if response.status_code != 200:
                logger.error(f"Error: {response.status_code}")
                logger.error(f"Response: {response.text}")
                break

            else:
                data = response.json()
                articles_count = len(data.get("articles", []))
                total_articles += articles_count

                logger.info(f"Page {page} fetched {articles_count} articles")
                all_data.append(data)

        except requests.exceptions.RequestException as e:
            logger.error(f"Error fetching page {page}: {e}")
            break

        except requests.exceptions.Timeout as e:
            logger.error(f"Timeout fetching page {page}: {e}")
            break

    logger.info(f"Fetch Operation Completed. Total articles fetched: {total_articles}")
    logger.info(f"Total data fetched: {len(all_data)}")
    return all_data

if __name__ == "__main__":
    logger.info("=" * 50)
    logger.info("Fetching Data Started")
    logger.info("=" * 50)

    try:

        logger.info("Step 1: Fetching Data from API")
        data = fetch()

        logger.info("Step 2: Uploading Data to GCS")
        bucket_name = os.getenv("GCS_BUCKET_NAME")
        timestamp = datetime.now().strftime("%Y%m%d_%H%M%S")
        data_filename = f"raw_data/fetch_dump_{timestamp}.json"
        upload_to_gcs(bucket_name, data, data_filename)

        logger.info("Step 3: Reading Data from GCS")
        all_articles = get_all_raw_data_from_gcs(bucket_name, prefix="raw_data/")

        logger.info("Step 4: Creating DataFrame from Data")
        df = articles_to_dataframe(all_articles)

        if not df.empty:
            logger.info("Step 5: Loading Data to BigQuery")
            dataset_id = os.getenv("BQ_DATASET_ID")
            table_id = os.getenv("BQ_TABLE_ID")
            load_to_bigquery(df, dataset_id, table_id)
        else:
            logger.warning("No data to load to BigQuery")

        logger.info("=" * 50)
        logger.info("Pipeline Completed Successfully")
        logger.info("=" * 50)

        log_uploaded = upload_log_to_gcs(bucket_name, log_filename)

        if log_uploaded:
            for handler in logger.handlers[:]:
                handler.close()
                logger.removeHandler(handler)
            
            try:
                os.remove(log_filename)
                print(f"Log file {log_filename} removed")
            except Exception as e:
                print(f"Error removing log file: {e}")
    except Exception as e:
        logger.error(f"Error: {e}")
        logger.error("Pipeline Failed")
        logger.error("=" * 50)
        exit(1)
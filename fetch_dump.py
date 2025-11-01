import requests
from datetime import datetime, timedelta
import os
from dotenv import load_dotenv
import logging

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

    for page in range(1, 5):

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
        data = fetch()
        print(data)
        logger.info("Fetching Data Completed")
        logger.info("=" * 50)
    
    except Exception as e:
        logger.error(f"Error: {e}")

    logger.info("=" * 50)
    logger.info("Fetching Data Ended")
    logger.info("=" * 50)

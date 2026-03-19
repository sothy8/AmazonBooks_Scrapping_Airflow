"""Amazon Books ETL DAG (Extract -> Transform -> Load).

Runs daily in Dockerized Airflow.

Tasks:
  1) Extract   : Scrape https://www.amazon.com/s?k=data+engineering+books
  2) Transform : Clean/normalize scraped records
  3) Load      : Save rows into MySQL (connectable from MySQL Workbench)

Notes:
  - Amazon may rate-limit/return CAPTCHA pages. In that case Extract returns an empty list.
  - MySQL connection string is read from env var BOOKS_MYSQL_URI (set in docker-compose.yml).
"""

from __future__ import annotations

from datetime import datetime, timedelta
import os
import re
import time
from urllib.parse import urlparse
from typing import Any

import pymysql
import requests
from bs4 import BeautifulSoup

from airflow import DAG
from airflow.providers.standard.operators.python import PythonOperator


AMAZON_SEARCH_URL = "https://www.amazon.com/s?k=data+engineering+books"

HEADERS = {
    "Referer": "https://www.amazon.com/",
    "Accept-Language": "en-US,en;q=0.9",
    "User-Agent": (
        "Mozilla/5.0 (Macintosh; Intel Mac OS X 10_15_7) "
        "AppleWebKit/537.36 (KHTML, like Gecko) "
        "Chrome/122.0.0.0 Safari/537.36"
    ),
}


def _is_captcha_page(soup: BeautifulSoup) -> bool:
    if soup is None:
        return False
    title = (soup.title.get_text(strip=True) if soup.title else "").lower()
    if "captcha" in title or "robot check" in title:
        return True
    if soup.select_one("form[action*='validateCaptcha']") is not None:
        return True
    if soup.find(id="captchacharacters") is not None:
        return True
    return False


def _parse_price_to_float(price_text: str | None) -> float | None:
    if not price_text:
        return None
    # Amazon can show multiple prices/formats; we take the first numeric price.
    # Examples:
    #   "$39.99"
    #   "$18.03 $19.92"
    #   "Kindle $9.99 Paperback $32.50"
    text = price_text.strip()

    # Pick the first number-like token.
    match = re.search(r"\d[\d,]*([\.,]\d+)?", text)
    if not match:
        return None

    token = match.group(0)
    # If both ',' and '.' exist, assume ',' is thousands separator.
    if "," in token and "." in token:
        token = token.replace(",", "")
    # If only ',' exists, it might be a decimal separator.
    elif "," in token and "." not in token:
        token = token.replace(",", ".")

    try:
        return float(token)
    except ValueError:
        return None


def _parse_price_currency(price_text: str | None) -> str | None:
    if not price_text:
        return None
    text = price_text.strip()
    if "$" in text:
        return "USD"
    # Often looks like: "KHR 199,999.20" (currency code + amount)
    match = re.match(r"^([A-Z]{3})\b", text)
    if match:
        return match.group(1)
    return None


def _parse_rating_to_float(rating_text: str | None) -> float | None:
    if not rating_text:
        return None
    # Example: "4.6 out of 5 stars"
    match = re.search(r"(\d+(?:\.\d+)?)", rating_text)
    if not match:
        return None
    try:
        return float(match.group(1))
    except ValueError:
        return None


def _extract_book_records_from_search(soup: BeautifulSoup, limit: int) -> list[dict[str, Any]]:
    records: list[dict[str, Any]] = []

    for item in soup.select("div[data-component-type='s-search-result']"):
        if len(records) >= limit:
            break

        title_el = (
            item.select_one("h2 a span")
            or item.select_one("h2 span")
            or item.select_one("span.a-size-medium.a-color-base")
            or item.select_one("span.a-text-normal")
        )
        if not title_el:
            continue
        title = title_el.get_text(strip=True)

        url_el = item.select_one("h2 a")
        product_url = None
        if url_el and url_el.get("href"):
            href = url_el.get("href")
            product_url = f"https://www.amazon.com{href}" if href.startswith("/") else href

        author = None
        # Amazon's author block is inconsistent; we take the first useful text we can find.
        author_container = item.select_one(".a-row.a-size-base.a-color-secondary")
        if author_container:
            parts = [
                el.get_text(strip=True)
                for el in author_container.select(".a-size-base")
                if el.get_text(strip=True)
            ]
            parts = [p for p in parts if p.lower() not in {"by"}]
            if parts:
                author = parts[0]

        price_text = None
        price_el = item.select_one("span.a-price > span.a-offscreen")
        if price_el:
            price_text = price_el.get_text(strip=True)

        rating_text = None
        rating_el = item.select_one("span.a-icon-alt")
        if rating_el:
            rating_text = rating_el.get_text(strip=True)

        records.append(
            {
                "title": title,
                "author": author,
                "price_text": price_text,
                "rating_text": rating_text,
                "product_url": product_url,
            }
        )

    return records


def extract(ti, **_context):
    """Scrape Amazon search results and push a list of dicts to XCom."""

    session = requests.Session()
    max_attempts = 3
    backoff_seconds = 2

    for attempt in range(1, max_attempts + 1):
        try:
            resp = session.get(AMAZON_SEARCH_URL, headers=HEADERS, timeout=(10, 25))
        except requests.RequestException as exc:
            if attempt >= max_attempts:
                print(f"Extract failed (network/timeout): {exc}")
                ti.xcom_push(key="raw_books", value=[])
                return
            time.sleep(backoff_seconds)
            backoff_seconds *= 2
            continue

        if resp.status_code != 200:
            if resp.status_code in (429, 503):
                # Usually a block/rate limit
                print(f"Extract blocked by Amazon (HTTP {resp.status_code}); returning empty dataset")
                ti.xcom_push(key="raw_books", value=[])
                return
            print(f"Extract failed (HTTP {resp.status_code}); returning empty dataset")
            ti.xcom_push(key="raw_books", value=[])
            return

        soup = BeautifulSoup(resp.text, "lxml")
        if _is_captcha_page(soup):
            print("Amazon returned a CAPTCHA/Robot Check page; returning empty dataset")
            ti.xcom_push(key="raw_books", value=[])
            return

        raw_books = _extract_book_records_from_search(soup, limit=50)
        print(f"Extracted {len(raw_books)} raw records")
        ti.xcom_push(key="raw_books", value=raw_books)
        return


def transform(ti, **context):
    """Clean records and push cleaned list to XCom."""

    raw_books: list[dict[str, Any]] = ti.xcom_pull(key="raw_books", task_ids="Extract") or []
    scrape_date = context.get("ds")  # YYYY-MM-DD (may be missing for some manual triggers in Airflow 3)
    if not scrape_date:
        logical_date = context.get("logical_date")
        if logical_date:
            scrape_date = logical_date.date().isoformat()
        else:
            data_interval_start = context.get("data_interval_start")
            if data_interval_start:
                scrape_date = data_interval_start.date().isoformat()
            else:
                scrape_date = datetime.utcnow().date().isoformat()

    cleaned: list[dict[str, Any]] = []
    seen = set()

    for row in raw_books:
        title = (row.get("title") or "").strip()
        if not title:
            continue

        author = (row.get("author") or None)
        if isinstance(author, str):
            author = author.strip() or None

        price_text = (row.get("price_text") or None)
        if isinstance(price_text, str):
            price_text = price_text.strip() or None

        rating_text = (row.get("rating_text") or None)
        if isinstance(rating_text, str):
            rating_text = rating_text.strip() or None

        product_url = (row.get("product_url") or None)
        if isinstance(product_url, str):
            product_url = product_url.strip() or None

        price = _parse_price_to_float(price_text)
        price_currency = _parse_price_currency(price_text)
        rating = _parse_rating_to_float(rating_text)

        dedupe_key = (title.lower(), (author or "").lower(), scrape_date)
        if dedupe_key in seen:
            continue
        seen.add(dedupe_key)

        cleaned.append(
            {
                "title": title,
                "author": author,
                "price": price,
                "price_currency": price_currency,
                "price_text": price_text,
                "rating": rating,
                "product_url": product_url,
                "scrape_date": scrape_date,
            }
        )

    print(f"Transformed {len(raw_books)} -> {len(cleaned)} cleaned records")
    ti.xcom_push(key="clean_books", value=cleaned)


def load(ti, **_context):
    """Insert cleaned records into MySQL."""

    mysql_uri = os.environ.get("BOOKS_MYSQL_URI")
    if not mysql_uri:
        raise RuntimeError("BOOKS_MYSQL_URI env var is not set")

    cleaned: list[dict[str, Any]] = ti.xcom_pull(key="clean_books", task_ids="Transform") or []
    if not cleaned:
        print("No cleaned records to load")
        return

    parsed = urlparse(mysql_uri)
    if not parsed.hostname or not parsed.username or parsed.password is None or not parsed.path:
        raise RuntimeError(
            "BOOKS_MYSQL_URI must look like mysql+pymysql://user:pass@host:3306/dbname"
        )

    db_name = parsed.path.lstrip("/")
    port = parsed.port or 3306

    create_table_sql = """
    CREATE TABLE IF NOT EXISTS amazon_books (
      id BIGINT AUTO_INCREMENT PRIMARY KEY,
      title VARCHAR(512) NOT NULL,
      author VARCHAR(255) NULL,
      price DOUBLE NULL,
      price_currency VARCHAR(8) NULL,
      price_text VARCHAR(64) NULL,
      rating DOUBLE NULL,
      product_url TEXT NULL,
      scrape_date DATE NOT NULL,
      created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
      UNIQUE KEY uq_title_author_date (title(255), author, scrape_date)
    ) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4;
    """

    upsert_sql = """
    INSERT INTO amazon_books (title, author, price, price_currency, price_text, rating, product_url, scrape_date)
    VALUES (%s, %s, %s, %s, %s, %s, %s, %s)
    ON DUPLICATE KEY UPDATE
      price = VALUES(price),
      price_currency = VALUES(price_currency),
      price_text = VALUES(price_text),
      rating = VALUES(rating),
      product_url = VALUES(product_url);
    """

    values = [
        (
            row.get("title"),
            row.get("author"),
            row.get("price"),
            row.get("price_currency"),
            row.get("price_text"),
            row.get("rating"),
            row.get("product_url"),
            row.get("scrape_date"),
        )
        for row in cleaned
    ]

    conn = pymysql.connect(
        host=parsed.hostname,
        user=parsed.username,
        password=parsed.password,
        database=db_name,
        port=port,
        charset="utf8mb4",
        autocommit=True,
        cursorclass=pymysql.cursors.Cursor,
    )
    try:
        with conn.cursor() as cursor:
            cursor.execute(create_table_sql)

            # Lightweight schema migration if the table already existed
            cursor.execute(
                """
                SELECT COUNT(*)
                FROM information_schema.columns
                WHERE table_schema = DATABASE()
                  AND table_name = 'amazon_books'
                  AND column_name = 'price_currency'
                """
            )
            if cursor.fetchone()[0] == 0:
                cursor.execute("ALTER TABLE amazon_books ADD COLUMN price_currency VARCHAR(8) NULL")

            cursor.execute(
                """
                SELECT COUNT(*)
                FROM information_schema.columns
                WHERE table_schema = DATABASE()
                  AND table_name = 'amazon_books'
                  AND column_name = 'price_text'
                """
            )
            if cursor.fetchone()[0] == 0:
                cursor.execute("ALTER TABLE amazon_books ADD COLUMN price_text VARCHAR(64) NULL")

            cursor.executemany(upsert_sql, values)
    finally:
        conn.close()

    print(f"Loaded {len(cleaned)} rows into MySQL table amazon_books")


default_args = {
    "owner": "airflow",
    "retries": 1,
    "retry_delay": timedelta(minutes=5),
}


with DAG(
    dag_id="amazon_books_etl",
    default_args=default_args,
    description="Daily ETL: scrape Amazon books -> clean -> load to MySQL",
    start_date=datetime(2026, 3, 19),
    schedule="@daily",
    catchup=False,
    tags=["etl", "amazon", "mysql"],
) as dag:
    task1 = PythonOperator(task_id="Extract", python_callable=extract)
    task2 = PythonOperator(task_id="Transform", python_callable=transform)
    task3 = PythonOperator(task_id="Load", python_callable=load)

    task1 >> task2 >> task3
# Amazon Books ETL (Airflow + Docker + MySQL)

This project runs an Airflow pipeline daily with 3 tasks:

- **Extract**: scrape Amazon search results for “data engineering books”
- **Transform**: clean / normalize the scraped records
- **Load**: save the cleaned rows into **MySQL** (viewable via **MySQL Workbench**)

This stack uses **MySQL only**:

- Airflow metadata DB: MySQL database `airflow`
- ETL output DB: MySQL database `amazon_books`

## Start (Docker)

From this folder:

```bash
docker compose up --build --remove-orphans
```

If you previously ran the Postgres-based version, `--remove-orphans` will clean up the old Postgres container.

If you want a completely fresh MySQL state (this deletes the MySQL volume), run:

```bash
docker compose down -v
docker compose up --build
```

- Airflow UI: http://localhost:8080
- Login: `admin` / `admin` (or `airflow` / `airflow`)

Airflow 3 note: the UI is served by the `api-server` service (not `webserver`).

Airflow 3 note: the default SimpleAuthManager uses `username:ROLE` in config; passwords are provided by `simple_auth_manager_passwords.json`.

## MySQL Workbench connection

- Host: `127.0.0.1`
- Port: `3307`
- User: `airflow`
- Password: `airflow`
- Database: `amazon_books`

## Notes

- Amazon may rate-limit or return CAPTCHA pages. The DAG handles this by returning an empty dataset if blocked.
- Data table created by the DAG (inside DB `amazon_books`): `amazon_books`.
# AmazonBooks_Scrapping_Airflow

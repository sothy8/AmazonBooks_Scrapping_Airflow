-- Initializes databases for a MySQL-only Airflow stack.
-- Runs automatically on first container startup when the MySQL data volume is empty.

CREATE DATABASE IF NOT EXISTS airflow
  DEFAULT CHARACTER SET utf8mb4
  DEFAULT COLLATE utf8mb4_0900_ai_ci;

CREATE DATABASE IF NOT EXISTS amazon_books
  DEFAULT CHARACTER SET utf8mb4
  DEFAULT COLLATE utf8mb4_0900_ai_ci;

-- Ensure the application user can access both schemas.
GRANT ALL PRIVILEGES ON airflow.* TO 'airflow'@'%';
GRANT ALL PRIVILEGES ON amazon_books.* TO 'airflow'@'%';

FLUSH PRIVILEGES;

import os
from dotenv import load_dotenv


load_dotenv()

required_env_vars = ['DB_HOST', 'DB_PORT', 'DB_NAME', 'DB_USER', 'DB_PASSWORD']
missing_vars = [var for var in required_env_vars if not os.getenv(var)]
if missing_vars:
    raise ValueError(f"Missing required environment variables: {', '.join(missing_vars)}")

DB_CONFIG = {
    'host': os.getenv('DB_HOST'),
    'port': os.getenv('DB_PORT'),
    'database': os.getenv('DB_NAME'),
    'user': os.getenv('DB_USER'),
    'password': os.getenv('DB_PASSWORD'),
    'driver': 'org.postgresql.Driver'
}

JDBC_URL = f"jdbc:postgresql://{DB_CONFIG['host']}:{DB_CONFIG['port']}/{DB_CONFIG['database']}"

CONNECTION_PROPERTIES = {
    'user': DB_CONFIG['user'],
    'password': DB_CONFIG['password'],
    'driver': DB_CONFIG['driver']
}

TABLES_TO_LOAD = [
    'actor', 'address', 'category', 'city', 'country', 'customer',
    'film', 'film_actor', 'film_category', 'inventory', 'language',
    'payment', 'rental', 'staff', 'store'
]

SPARK_CONFIG = {
    'app_name': os.getenv('SPARK_APP_NAME', 'PostgreSQL Exercises'),
    'hadoop_home': os.getenv('HADOOP_HOME'),
    'postgres_jdbc_jar': os.getenv('POSTGRES_JDBC_JAR'),
    'log_level': os.getenv('LOG_LEVEL', 'INFO')
}

if not SPARK_CONFIG['hadoop_home']:
    raise ValueError("HADOOP_HOME environment variable is required")
if not SPARK_CONFIG['postgres_jdbc_jar']:
    raise ValueError("POSTGRES_JDBC_JAR environment variable is required")

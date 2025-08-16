import yaml
import mysql.connector
import os

def get_db_connection():
    # Load YAML config
    config_path = os.path.join(os.path.dirname(__file__), '..', 'config', 'data.yml')
    with open(config_path, 'r') as f:
        config = yaml.safe_load(f)

    rds_conf = config['rds']

    # Create MySQL connection
    conn = mysql.connector.connect(
        host=rds_conf['host'],
        port=rds_conf['port'],
        user=rds_conf['user'],
        password=rds_conf['password'],
        database=rds_conf['database']
    )
    return conn, config

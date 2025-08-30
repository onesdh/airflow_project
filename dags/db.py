from sqlalchemy import create_engine
from config import DB_CONFIG

def get_engine():
    """
    PostgreSQL SQLAlchemy Engine 생성
    """
    user = DB_CONFIG["user"]
    password = DB_CONFIG["password"]
    host = DB_CONFIG["host"]
    port = DB_CONFIG["port"]
    database = DB_CONFIG["database"]

    url = f"postgresql://{user}:{password}@{host}:{port}/{database}"
    print("URL :----------------------------")
    print(url)
    engine = create_engine(url)
    return engine
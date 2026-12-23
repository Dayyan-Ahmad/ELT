from sqlalchemy import text, create_engine
import os;
from dotenv import load_dotenv
import pandas as pd;
load_dotenv();

user= os.getenv("DB_USER");
password= os.getenv("DB_PASSWORD");
host= os.getenv("DB_HOST");
port= os.getenv("DB_PORT");
source_db= os.getenv("SOURCE_DB");
target_db= os.getenv("TARGET_DB");

snowflake_account = os.getenv("SNOWFLAKE_ACCOUNT");
snowflake_user= os.getenv("SNOWFLAKE_USER");
snowflake_password= os.getenv("SNOWFLAKE_PASSWORD");
snowflake_role= os.getenv("SNOWFLAKE_ROLE");
snowflake_warehouse= os.getenv("SNOWFLAKE_WAREHOUSE");
snowflake_database= os.getenv("SNOWFLAKE_DATABASE");
snowflake_schema= os.getenv("SNOWFLAKE_SCHEMA");

def extractData(engine, query, params=None):
    df = pd.read_sql(query,engine,params=params);
    print(df.head());
    return df;
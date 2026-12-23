from db import extractData, host, password, port, snowflake_account, snowflake_database, snowflake_password, snowflake_role, snowflake_schema, snowflake_user, snowflake_warehouse, source_db, target_db, user
from sqlalchemy import create_engine;
from dotenv import load_dotenv;
from snowflake.sqlalchemy import URL;
import os;
load_dotenv();

def loadRawData():
    print("Establishing connection to the source database...");
    sourceEngine = create_engine(f"postgresql+psycopg2://{user}:{password}@{host}:{port}/{source_db}");
    print("Connection established");

    print("Extracting data from the source database...");
    products = extractData(sourceEngine, "SELECT productid,name,productnumber,color,modifieddate FROM production.product");
    customers = extractData(sourceEngine, "SELECT customerid,personid,storeid,territoryid FROM sales.customer");
    ordersHeaders= extractData(sourceEngine, "SELECT salesorderid, orderdate, customerid FROM sales.salesorderheader");
    ordersDetails = extractData(sourceEngine, "SELECT salesorderid, salesorderdetailid, productid, orderqty, unitprice From sales.salesorderdetail");
    print("Data extracted successfully");

    print("Establishing connection to the target database...");
    targetEngine = create_engine(URL(
        account = snowflake_account,
        user = snowflake_user,
        password= snowflake_password,
        database= snowflake_database,
        schema= snowflake_schema,
        warehouse= snowflake_warehouse,
        role= snowflake_role,
    ));

    print("Connection established");

    print("Loading data into the target database...");
    products.to_sql("products", targetEngine,if_exists="replace", index=False);
    customers.to_sql("customers", targetEngine, if_exists="replace", index=False);
    ordersHeaders.to_sql("orders_headers", targetEngine, if_exists="replace", index=False);
    ordersDetails.to_sql("orders_details", targetEngine, if_exists="replace", index=False);
    print("Data loaded successfully");

def main():
    loadRawData();

if __name__ == "__main__":
    main();

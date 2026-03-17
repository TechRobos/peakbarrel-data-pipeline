import pandas as pd
from sqlalchemy import create_engine
from extract import fetch_fuel_price

def load_to_postgres():

    df = fetch_fuel_price()

    engine = create_engine(
        "postgresql://postgres:postgres@localhost:5432/peakbarrel_dw"
    )

    df.to_sql(
        name="raw_fuel_price",
        con=engine,
        if_exists="append",   # guna append sebab table dah wujud
        index=False
    )

    print("✅ Data loaded into PostgreSQL successfully!")

if __name__ == "__main__":
    load_to_postgres()
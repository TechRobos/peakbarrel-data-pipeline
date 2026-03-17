import requests
import pandas as pd

def fetch_fuel_price():
    url = "https://api.data.gov.my/data-catalogue?id=fuelprice&limit=100"

    response = requests.get(url)

    if response.status_code == 200:
        data = response.json()
        print("✅ Data fetched successfully!")

        # Convert to DataFrame
        df = pd.DataFrame(data)

        # Convert date column
        df['date'] = pd.to_datetime(df['date'])

        print("\n📊 Preview Data:")
        print(df.head())

        return df

    else:
        print("❌ Failed to fetch data")
        print(response.status_code)


if __name__ == "__main__":
    fetch_fuel_price()
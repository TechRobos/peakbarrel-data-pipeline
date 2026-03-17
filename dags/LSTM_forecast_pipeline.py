import pandas as pd
import psycopg2
import numpy as np

from tensorflow.keras.models import Sequential
from tensorflow.keras.layers import LSTM, Dense

from datetime import datetime, timedelta


# =========================
# DATABASE CONNECTION
# =========================

conn = psycopg2.connect(
    host="postgres",          # penting untuk docker
    database="peakbarrel_dw",
    user="airflow",
    password="airflow"
)

cursor = conn.cursor()


# =========================
# LOAD DATA FROM DW
# =========================

print("Loading data from Data Warehouse...")

query = """
SELECT date, ron95, ron97, diesel
FROM fact_fuel_price
ORDER BY date
"""

df = pd.read_sql(query, conn)

print("Rows loaded:", len(df))


# =========================
# FORECAST FUNCTION
# =========================

def train_and_forecast(series):

    prices = series.values
    window = 7

    X = []
    y = []

    for i in range(len(prices) - window):
        X.append(prices[i:i+window])
        y.append(prices[i+window])

    X = np.array(X)
    y = np.array(y)

    X = X.reshape((X.shape[0], X.shape[1], 1))

    # =========================
    # MODEL
    # =========================

    model = Sequential()

    model.add(LSTM(50, return_sequences=True))
    model.add(LSTM(50))
    model.add(Dense(1))

    model.compile(
        optimizer='adam',
        loss='mse'
    )

    model.fit(
        X,
        y,
        epochs=20,
        batch_size=8,
        verbose=0
    )

    # =========================
    # FORECAST NEXT WEEK
    # =========================

    last_sequence = prices[-window:]
    last_sequence = last_sequence.reshape((1, window, 1))

    prediction = model.predict(last_sequence)

    return float(prediction[0][0])


# =========================
# TRAIN MODELS
# =========================

print("Training RON95 model...")
ron95_pred = train_and_forecast(df["ron95"])

print("Training RON97 model...")
ron97_pred = train_and_forecast(df["ron97"])

print("Training Diesel model...")
diesel_pred = train_and_forecast(df["diesel"])


# =========================
# FORECAST DATE
# =========================

forecast_date = datetime.today() + timedelta(days=7)


# =========================
# INSERT FORECAST INTO DW
# =========================

cursor.execute("""
INSERT INTO fact_oil_forecast
(
forecast_date,
predicted_ron95,
predicted_ron97,
predicted_diesel,
model_version
)
VALUES (%s,%s,%s,%s,%s)
""", (
forecast_date,
ron95_pred,
ron97_pred,
diesel_pred,
"lstm_v1"
))

conn.commit()


# =========================
# LOG OUTPUT
# =========================

print("Forecast inserted successfully")
print("RON95:", ron95_pred)
print("RON97:", ron97_pred)
print("Diesel:", diesel_pred)


cursor.close()
conn.close()
import os
import pandas as pd
import psycopg2
import streamlit as st

# PostgreSQL connection parameters (from environment variables)
POSTGRES_HOST = os.getenv('POSTGRES_HOST', 'postgres')
POSTGRES_PORT = os.getenv('POSTGRES_PORT', '5432')
POSTGRES_DB = os.getenv('POSTGRES_DB', 'analytics')
POSTGRES_USER = os.getenv('POSTGRES_USER', 'admin')
POSTGRES_PASSWORD = os.getenv('POSTGRES_PASSWORD', 'admin')

@st.cache_resource
def get_connection():
    conn = psycopg2.connect(
        host=POSTGRES_HOST,
        port=POSTGRES_PORT,
        dbname=POSTGRES_DB,
        user=POSTGRES_USER,
        password=POSTGRES_PASSWORD
    )
    return conn

def query(sql):
    conn = get_connection()
    df = pd.read_sql(sql, conn)
    conn.close()
    return df

st.set_page_config(page_title="ETL Dashboard", layout="wide")
st.title("📊 ETL Pipeline Dashboard")

# Refresh button
if st.button('Refresh Data'):
    st.cache_resource.clear()

# Get available dates from table names
try:
    available_tables = query("SELECT table_name FROM information_schema.tables WHERE table_name LIKE 'dau_%'")
    dates = [t.replace('dau_', '').replace('_', '-') for t in available_tables['table_name']]
    dates = sorted(list(set(dates)), reverse=True)
except Exception as e:
    dates = []
    st.error(f"Error connecting to database or no data found: {e}")

if not dates:
    st.warning("No data found in PostgreSQL. Please trigger the Airflow DAG first.")
    st.stop()

selected_date = st.sidebar.selectbox("Select Date", dates)
date_suffix = selected_date.replace('-', '_')

# 1️⃣ Total events
total_events_df = query(f"SELECT SUM(daily_active_users) AS total_events FROM dau_{date_suffix}")
if not total_events_df.empty and total_events_df['total_events'].iloc[0] is not None:
    total_events = int(total_events_df['total_events'].iloc[0])
else:
    total_events = 0

col1, col2, col3 = st.columns(3)
col1.metric(label="Total Events", value=f"{total_events:,}")

# 2️⃣ Daily Active Users (time series - showing historical if available)
dau_df = query(f"SELECT event_date, daily_active_users FROM dau_{date_suffix}")
if not dau_df.empty:
    dau_df['event_date'] = pd.to_datetime(dau_df['event_date'])
    dau_df = dau_df.sort_values('event_date')
    st.subheader(f"DAU for {selected_date}")
    st.line_chart(dau_df.set_index('event_date')['daily_active_users'])
else:
    st.write("No DAU data available for this date.")

# 3️⃣ Top‑selling product
top_product_df = query(f"SELECT product_id, revenue FROM top_products_{date_suffix} ORDER BY revenue DESC LIMIT 5")
if not top_product_df.empty:
    st.subheader("Top-Selling Products")
    st.bar_chart(top_product_df.set_index('product_id')['revenue'])
    
    top_p = top_product_df.iloc[0]
    col2.metric(label="Top Product ID", value=str(int(top_p['product_id'])))
    col3.metric(label="Max Revenue", value=f"${top_p['revenue']:,.2f}")
else:
    st.write("No top‑product data available for this date.")

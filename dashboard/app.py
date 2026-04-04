import streamlit as st
import sqlite3
import pandas as pd
import plotly.express as px
import plotly.graph_objects as go
from datetime import datetime
import time

st.set_page_config(
    page_title="Fraud Detection Dashboard",
    page_icon="🚨",
    layout="wide"
)

DB_PATH = r"D:\bigdata\spark_jobs\fraud_data.db"

def get_data():
    conn = sqlite3.connect(DB_PATH)
    df = pd.read_sql_query("SELECT * FROM transactions", conn)
    conn.close()
    return df

def get_summary(df):
    total = len(df)
    total_fraud = df['is_fraud'].sum()
    fraud_rate = (total_fraud / total * 100) if total > 0 else 0
    avg_fraud_amount = df[df['is_fraud'] == 1]['amount'].mean() if total_fraud > 0 else 0
    return total, total_fraud, fraud_rate, avg_fraud_amount

st.title("Real-Time E-Commerce Fraud Detection Pipeline")
st.markdown("Live monitoring dashboard — Kafka + Spark Structured Streaming + Isolation Forest")

placeholder = st.empty()

while True:
    df = get_data()
    total, total_fraud, fraud_rate, avg_fraud_amount = get_summary(df)

    with placeholder.container():

        col1, col2, col3, col4 = st.columns(4)
        col1.metric("Total Transactions", f"{total:,}")
        col2.metric("Fraud Alerts", f"{int(total_fraud):,}")
        col3.metric("Fraud Rate", f"{fraud_rate:.2f}%")
        col4.metric("Avg Fraud Amount", f"₹{avg_fraud_amount:,.2f}")

        st.markdown("---")

        col5, col6 = st.columns(2)

        with col5:
            st.subheader("Fraud by Reason")
            fraud_df = df[df['is_fraud'] == 1]
            if not fraud_df.empty:
                reason_counts = fraud_df['reason'].value_counts().reset_index()
                reason_counts.columns = ['reason', 'count']
                fig1 = px.pie(
                    reason_counts,
                    names='reason',
                    values='count',
                    color_discrete_sequence=px.colors.qualitative.Set3
                )
                st.plotly_chart(fig1, use_container_width=True)

        with col6:
            st.subheader("Transaction Amount Distribution")
            fig2 = px.histogram(
                df,
                x='amount',
                color=df['is_fraud'].map({0: 'Normal', 1: 'Fraud'}),
                nbins=50,
                barmode='overlay',
                color_discrete_map={'Normal': '#2ecc71', 'Fraud': '#e74c3c'}
            )
            st.plotly_chart(fig2, use_container_width=True)

        st.subheader("Fraud by Merchant")
        if not fraud_df.empty:
            merchant_fraud = fraud_df['merchant'].value_counts().reset_index()
            merchant_fraud.columns = ['merchant', 'fraud_count']
            fig3 = px.bar(
                merchant_fraud,
                x='merchant',
                y='fraud_count',
                color='fraud_count',
                color_continuous_scale='Reds'
            )
            st.plotly_chart(fig3, use_container_width=True)

        st.subheader("Latest Fraud Alerts")
        if not fraud_df.empty:
            latest_fraud = fraud_df[['transaction_id', 'user_id', 'amount',
                                      'merchant', 'reason', 'anomaly_score',
                                      'timestamp']]\
                .sort_values('timestamp', ascending=False)\
                .head(10)
            st.dataframe(
                latest_fraud,
                use_container_width=True,
                hide_index=True
            )
        else:
            st.info("No fraud detected yet...")

        st.caption(f"Last updated: {datetime.now().strftime('%H:%M:%S')} — refreshing every 10 seconds")

    time.sleep(10)
    placeholder.empty()
import os
import streamlit as st
import pandas as pd
import plotly.express as px
from databricks import sql
from dotenv import load_dotenv

load_dotenv(os.path.join(os.path.dirname(__file__), '..', '.env'))

@st.cache_resource
def get_connection():
    return sql.connect(
        server_hostname=os.environ["DATABRICKS_SERVER_HOSTNAME"],
        http_path=os.environ["DATABRICKS_HTTP_PATH"],
        access_token=os.environ["DATABRICKS_TOKEN"],
    )

def run_query(sql_str: str) -> pd.DataFrame:
    conn = get_connection()
    with conn.cursor() as cursor:
        cursor.execute(sql_str)
        return cursor.fetchall_arrow().to_pandas()

# ── Page ──────────────────────────────────────────────────────────────────────
st.set_page_config(page_title="E-Commerce Analytics", page_icon="🛒", layout="wide")
st.title("🛒 E-Commerce Analytics Dashboard")
st.caption("Powered by Databricks + dbt + Streamlit")

# ── KPIs ──────────────────────────────────────────────────────────────────────
st.subheader("Key Metrics")
col1, col2, col3, col4 = st.columns(4)

try:
    kpi = run_query("""
        SELECT
            SUM(total_revenue)   AS total_revenue,
            SUM(order_count)     AS total_orders,
            AVG(avg_order_value) AS avg_order_value
        FROM ecommerce.gold.revenue_by_category
    """)
    col1.metric("💰 Total Revenue",   f"${kpi['total_revenue'][0]:,.2f}")
    col2.metric("📦 Total Orders",    f"{int(kpi['total_orders'][0]):,}")
    col3.metric("🧾 Avg Order Value", f"${kpi['avg_order_value'][0]:,.2f}")

    r = run_query("SELECT SUM(total_refunds) AS r FROM ecommerce.gold.refund_rate")
    col4.metric("↩️ Total Refunds", f"{int(r['r'][0]):,}")
except Exception as e:
    st.error(f"KPI load error: {e}")

st.divider()

# ── Revenue by Category ───────────────────────────────────────────────────────
st.subheader("📊 Revenue by Category")
try:
    df = run_query("""
        SELECT category, SUM(total_revenue) AS total_revenue
        FROM ecommerce.gold.revenue_by_category
        GROUP BY category ORDER BY total_revenue DESC
    """)
    fig = px.bar(df, x="category", y="total_revenue", color="category",
                 title="Total Revenue by Category",
                 labels={"total_revenue": "Revenue ($)", "category": "Category"})
    st.plotly_chart(fig, use_container_width=True)
except Exception as e:
    st.error(f"Revenue chart error: {e}")

st.divider()

# ── Top Products ──────────────────────────────────────────────────────────────
st.subheader("🏆 Top 10 Products by Revenue")
try:
    df2 = run_query("""
        SELECT product_name, category, total_revenue, total_orders
        FROM ecommerce.gold.top_products LIMIT 10
    """)
    fig2 = px.bar(df2, x="total_revenue", y="product_name", orientation="h",
                  color="category", title="Top 10 Products",
                  labels={"total_revenue": "Revenue ($)", "product_name": "Product"})
    fig2.update_layout(yaxis=dict(autorange="reversed"))
    st.plotly_chart(fig2, use_container_width=True)
except Exception as e:
    st.error(f"Products chart error: {e}")

st.divider()

# ── Refund Rate ───────────────────────────────────────────────────────────────
st.subheader("↩️ Refund Rate by Category")
try:
    df3 = run_query("""
        SELECT category, refund_rate_pct, total_refunds, total_orders
        FROM ecommerce.gold.refund_rate ORDER BY refund_rate_pct DESC
    """)
    fig3 = px.bar(df3, x="category", y="refund_rate_pct",
                  color="refund_rate_pct", color_continuous_scale="reds",
                  title="Refund Rate % by Category",
                  labels={"refund_rate_pct": "Refund Rate (%)"})
    st.plotly_chart(fig3, use_container_width=True)
    st.dataframe(df3, use_container_width=True)
except Exception as e:
    st.error(f"Refund chart error: {e}")
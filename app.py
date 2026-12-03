"""Streamlit dashboard: live view of the crypto trade stream stored in Postgres.

Run locally:   streamlit run app.py
On Streamlit Community Cloud, set DATABASE_URL in the app's Secrets.
"""

import os

import altair as alt
import pandas as pd
import psycopg
import streamlit as st

st.set_page_config(page_title="Crypto Trade Stream", page_icon="📈", layout="wide")

SYMBOLS = ["BTC-USD", "ETH-USD", "SOL-USD"]
# Fixed categorical colors: each coin keeps its color on every chart
SYMBOL_COLORS = ["#257de0", "#f47230", "#00b894"]
COLOR = alt.Color("symbol:N", title="Symbol",
                  scale=alt.Scale(domain=SYMBOLS, range=SYMBOL_COLORS),
                  legend=alt.Legend(orient="top"))


def database_url() -> str:
    """Prefer Streamlit secrets (cloud), fall back to env var / local default."""
    try:
        if "DATABASE_URL" in st.secrets:
            return st.secrets["DATABASE_URL"]
    except Exception:
        pass  # no secrets file locally
    from dotenv import load_dotenv
    load_dotenv()
    return os.getenv("DATABASE_URL", "postgresql://crypto_user:crypto_pass@localhost:5433/crypto")


@st.cache_resource
def get_conn():
    return psycopg.connect(database_url(), autocommit=True)


def query(sql: str, params: tuple = ()) -> pd.DataFrame:
    """Run a read query and return a DataFrame; reconnect once if the link dropped."""
    for attempt in range(2):
        try:
            with get_conn().cursor() as cur:
                cur.execute(sql, params)
                cols = [d.name for d in cur.description]
                return pd.DataFrame(cur.fetchall(), columns=cols)
        except psycopg.OperationalError:
            get_conn.clear()
            if attempt == 1:
                raise
    return pd.DataFrame()


# ------------------------------------------------------------------ controls
st.title("📈 Live Crypto Trade Stream")
st.caption("Coinbase trades → Kafka → Postgres → this dashboard. Refreshes automatically every 2 seconds.")

c1, c2, c3 = st.columns([2, 2, 3])
window_min = c1.selectbox("Time window", [5, 15, 30, 60], index=1, format_func=lambda m: f"Last {m} min")
picked = c2.multiselect("Symbols", SYMBOLS, default=SYMBOLS)
symbols = tuple(picked) or tuple(SYMBOLS)


# ------------------------------------------------------------- live section
@st.fragment(run_every="2s")
def live_view():
    interval = f"{window_min} minutes"

    # ---- health / freshness
    health = query("""
        SELECT count(*) AS total_rows,
               max(event_time) AS last_event,
               extract(epoch FROM now() - max(ingested_at)) AS secs_since_insert
        FROM trades
    """)
    total_rows = int(health.total_rows[0])
    if total_rows == 0:
        st.info("No trades stored yet. Start the producer and consumers.")
        return
    secs = float(health.secs_since_insert[0] or 0)
    if secs > 60:
        st.warning(f"No new trades for {secs / 60:.0f} min: the producer is offline, so this shows the last stored data.")

    # ---- summary numbers
    kpi = query("""
        SELECT count(*) AS n,
               coalesce(sum(notional), 0) AS usd,
               coalesce(sum(notional) FILTER (WHERE side = 'BUY'), 0) AS buy_usd,
               percentile_cont(0.5) WITHIN GROUP (ORDER BY extract(epoch FROM ingested_at - event_time)) AS latency
        FROM trades
        WHERE event_time > (SELECT max(event_time) FROM trades) - %s::interval
          AND symbol = ANY(%s)
    """, (interval, list(symbols)))
    btc = query("""
        SELECT
          (SELECT price FROM trades WHERE symbol = 'BTC-USD' ORDER BY event_time DESC LIMIT 1) AS last,
          (SELECT price FROM trades WHERE symbol = 'BTC-USD'
             AND event_time <= (SELECT max(event_time) FROM trades) - interval '5 minutes'
           ORDER BY event_time DESC LIMIT 1) AS prev
    """)
    alerts_n = query("""
        SELECT count(*) AS n FROM trade_alerts
        WHERE event_time > (SELECT max(event_time) FROM trades) - %s::interval AND symbol = ANY(%s)
    """, (interval, list(symbols)))

    n, usd, buy_usd = int(kpi.n[0]), float(kpi.usd[0]), float(kpi.buy_usd[0])
    m1, m2, m3, m4, m5, m6 = st.columns(6)
    m1.metric(f"Trades ({window_min} min)", f"{n:,}")
    m2.metric(f"USD volume ({window_min} min)", f"${usd:,.0f}")
    m3.metric("Buy share of volume", f"{(buy_usd / usd * 100) if usd else 0:.1f}%")
    last, prev = btc["last"][0], btc["prev"][0]
    delta = f"{(last / prev - 1) * 100:+.3f}% vs 5 min ago" if last and prev else None
    m4.metric("BTC last price", f"${last:,.2f}" if last else "—", delta)
    lat = kpi.latency[0]
    m5.metric(f"Alerts ({window_min} min)", f"{int(alerts_n.n[0])}")
    # Seconds from the trade happening on the exchange to the row landing in Postgres
    m6.metric("Median pipeline latency", f"{lat:.1f} s" if lat is not None else "—")

    # ---- chart 1: indexed price moves (one axis for coins of very different price)
    prices = query("""
        SELECT date_bin('10 seconds', event_time, timestamptz '2000-01-01') AS t, symbol, avg(price) AS price
        FROM trades
        WHERE event_time > (SELECT max(event_time) FROM trades) - %s::interval AND symbol = ANY(%s)
        GROUP BY 1, 2 ORDER BY 1
    """, (interval, list(symbols)))

    # ---- derived results from the stream processor
    minutes = query("""
        SELECT minute, symbol, trade_count, notional, buy_notional, vwap, high, low
        FROM minute_stats
        WHERE minute > (SELECT max(minute) FROM minute_stats) - %s::interval AND symbol = ANY(%s)
        ORDER BY minute
    """, (interval, list(symbols)))

    # Show every time in UTC: strip the timezone so the browser does not shift it
    if not prices.empty:
        prices["t"] = pd.to_datetime(prices["t"], utc=True).dt.tz_localize(None)
    if not minutes.empty:
        minutes["minute"] = pd.to_datetime(minutes["minute"], utc=True).dt.tz_localize(None)

    left, right = st.columns(2)
    with left:
        st.subheader("Price move since window start (%)")
        if not prices.empty:
            prices["price"] = prices["price"].astype(float)
            prices["pct"] = prices.groupby("symbol")["price"].transform(lambda s: (s / s.iloc[0] - 1) * 100)
            chart = alt.Chart(prices).mark_line(strokeWidth=2).encode(
                x=alt.X("t:T", title="Time (UTC)", axis=alt.Axis(format="%H:%M", tickCount=8)),
                y=alt.Y("pct:Q", title="% change"),
                color=COLOR,
                tooltip=[alt.Tooltip("t:T", title="Time", format="%H:%M:%S"), "symbol:N",
                         alt.Tooltip("price:Q", title="Avg price", format=",.2f"),
                         alt.Tooltip("pct:Q", title="% change", format="+.3f")],
            ).properties(height=300)
            st.altair_chart(chart, width="stretch")

    with right:
        st.subheader("USD volume per minute (stream processor)")
        if not minutes.empty:
            chart = alt.Chart(minutes).mark_bar(stroke="white", strokeWidth=1).encode(
                x=alt.X("hoursminutes(minute):O", title="Minute (UTC)", axis=alt.Axis(labelAngle=0)),
                y=alt.Y("notional:Q", title="USD traded", stack="zero"),
                color=COLOR,
                tooltip=[alt.Tooltip("minute:T", format="%H:%M"), "symbol:N",
                         alt.Tooltip("notional:Q", title="USD", format=",.0f"),
                         alt.Tooltip("trade_count:Q", title="Trades")],
            ).properties(height=300)
            st.altair_chart(chart, width="stretch")

    left, right = st.columns(2)
    with left:
        st.subheader("Trades per minute")
        if not minutes.empty:
            chart = alt.Chart(minutes).mark_line(strokeWidth=2, point=alt.OverlayMarkDef(size=40)).encode(
                x=alt.X("minute:T", title="Minute (UTC)", axis=alt.Axis(format="%H:%M", tickCount=8)),
                y=alt.Y("trade_count:Q", title="Trades"),
                color=COLOR,
                tooltip=[alt.Tooltip("minute:T", format="%H:%M"), "symbol:N", "trade_count:Q"],
            ).properties(height=280)
            st.altair_chart(chart, width="stretch")

    with right:
        st.subheader("Buy pressure: share of USD volume from buyers")
        if not minutes.empty:
            agg = minutes.groupby("symbol", as_index=False)[["buy_notional", "notional"]].sum()
            agg["buy_pct"] = agg["buy_notional"] / agg["notional"] * 100
            bars = alt.Chart(agg).mark_bar(cornerRadiusTopRight=4, cornerRadiusBottomRight=4).encode(
                y=alt.Y("symbol:N", title=None, sort=SYMBOLS),
                x=alt.X("buy_pct:Q", title="% of volume bought", scale=alt.Scale(domain=[0, 100]), axis=alt.Axis(values=[0, 25, 50, 75, 100])),
                color=alt.Color("symbol:N", scale=alt.Scale(domain=SYMBOLS, range=SYMBOL_COLORS), legend=None),
                tooltip=["symbol:N", alt.Tooltip("buy_pct:Q", title="Buy %", format=".1f")],
            )
            midline = alt.Chart(pd.DataFrame({"x": [50]})).mark_rule(strokeDash=[4, 4], color="#666666").encode(x="x:Q")
            st.altair_chart((bars + midline).properties(height=280), width="stretch")

    # ---- tables: latest window stats and alerts
    left, right = st.columns(2)
    with left:
        st.subheader("Latest 1-minute windows: VWAP vs range")
        if not minutes.empty:
            latest = minutes.sort_values("minute", ascending=False).head(9).copy()
            latest["minute"] = pd.to_datetime(latest["minute"]).dt.strftime("%H:%M UTC")
            st.dataframe(
                latest[["minute", "symbol", "trade_count", "vwap", "low", "high", "notional"]],
                hide_index=True, width="stretch",
                column_config={
                    "minute": "Minute", "symbol": "Symbol",
                    "trade_count": st.column_config.NumberColumn("Trades"),
                    "vwap": st.column_config.NumberColumn("VWAP", format="$%.2f"),
                    "low": st.column_config.NumberColumn("Low", format="$%.2f"),
                    "high": st.column_config.NumberColumn("High", format="$%.2f"),
                    "notional": st.column_config.NumberColumn("USD", format="$%.0f"),
                })
    with right:
        st.subheader("🚨 Trade alerts")
        alerts = query("""
            SELECT event_time, symbol, side, alert_type, notional, zscore
            FROM trade_alerts WHERE symbol = ANY(%s)
            ORDER BY event_time DESC LIMIT 10
        """, (list(symbols),))
        if alerts.empty:
            st.write("No alerts yet.")
        else:
            alerts["event_time"] = pd.to_datetime(alerts["event_time"], utc=True).dt.strftime("%H:%M:%S UTC")
            st.dataframe(alerts, hide_index=True, width="stretch", column_config={
                "event_time": "Time", "symbol": "Symbol", "side": "Side", "alert_type": "Rule",
                "notional": st.column_config.NumberColumn("USD", format="$%.0f"),
                "zscore": st.column_config.NumberColumn("z-score", format="%.2f"),
            })

    st.caption(f"{total_rows:,} trades stored in total · last trade {pd.Timestamp(health.last_event[0]).tz_convert('UTC'):%Y-%m-%d %H:%M:%S} UTC")


live_view()

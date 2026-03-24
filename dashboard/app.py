"""
dashboard/app.py
----------------
Dash dashboard reading directly from gold Delta tables via pandas.

Does NOT require a running Spark session — reads the parquet files
that Delta Lake writes underneath each table.

Run:
    python dashboard/app.py
Then open: http://localhost:8050
"""

import os
import glob
import pandas as pd
import dash
from dash import dcc, html, Input, Output
import plotly.express as px
import plotly.graph_objects as go

GOLD_DIR = "./lakehouse/gold"


# ---------------------------------------------------------------------------
# Data loading — read Delta tables as plain parquet (no Spark needed)
# ---------------------------------------------------------------------------

def read_gold_table(name: str) -> pd.DataFrame:
    """
    Delta Lake tables are stored as parquet files plus a _delta_log/.
    We can read them directly with pandas without starting Spark.
    """
    path = os.path.join(GOLD_DIR, name)
    files = glob.glob(os.path.join(path, "*.parquet"))
    if not files:
        return pd.DataFrame()
    return pd.concat([pd.read_parquet(f) for f in files], ignore_index=True)


def load_all():
    hourly    = read_gold_table("hourly_stats")
    daily     = read_gold_table("daily_revenue")
    payments  = read_gold_table("payment_type_stats")
    locations = read_gold_table("location_stats")
    passengers = read_gold_table("passenger_stats")
    return hourly, daily, payments, locations, passengers


# ---------------------------------------------------------------------------
# App
# ---------------------------------------------------------------------------

app = dash.Dash(__name__, title="NYC Taxi Delta Lakehouse")

CARD_STYLE = {
    'backgroundColor': 'white', 'borderRadius': '8px',
    'padding': '16px 24px', 'boxShadow': '0 1px 4px rgba(0,0,0,0.1)',
    'borderLeft': '4px solid {color}', 'flex': '1', 'minWidth': '160px'
}

app.layout = html.Div(
    style={'fontFamily': 'Arial, sans-serif', 'padding': '24px', 'backgroundColor': '#f4f6f9'},
    children=[
        html.H1("🚕 NYC Taxi Delta Lakehouse Dashboard",
                style={'textAlign': 'center', 'color': '#2c3e50', 'marginBottom': '4px'}),
        html.P("Gold layer aggregations — Bronze → Silver → Gold pipeline",
               style={'textAlign': 'center', 'color': '#7f8c8d', 'marginBottom': '24px'}),

        # KPI row
        html.Div(id='kpis', style={'display': 'flex', 'gap': '16px', 'marginBottom': '24px', 'flexWrap': 'wrap'}),

        # Row 1
        html.Div(style={'display': 'grid', 'gridTemplateColumns': '1fr 1fr', 'gap': '16px', 'marginBottom': '16px'}, children=[
            html.Div(dcc.Graph(id='daily-revenue'), style={'backgroundColor': 'white', 'borderRadius': '8px', 'padding': '8px', 'boxShadow': '0 1px 4px rgba(0,0,0,0.1)'}),
            html.Div(dcc.Graph(id='hourly-trips'),  style={'backgroundColor': 'white', 'borderRadius': '8px', 'padding': '8px', 'boxShadow': '0 1px 4px rgba(0,0,0,0.1)'}),
        ]),

        # Row 2
        html.Div(style={'display': 'grid', 'gridTemplateColumns': '1fr 1fr', 'gap': '16px', 'marginBottom': '16px'}, children=[
            html.Div(dcc.Graph(id='payment-tips'),   style={'backgroundColor': 'white', 'borderRadius': '8px', 'padding': '8px', 'boxShadow': '0 1px 4px rgba(0,0,0,0.1)'}),
            html.Div(dcc.Graph(id='top-locations'),  style={'backgroundColor': 'white', 'borderRadius': '8px', 'padding': '8px', 'boxShadow': '0 1px 4px rgba(0,0,0,0.1)'}),
        ]),

        # Row 3
        html.Div(style={'display': 'grid', 'gridTemplateColumns': '1fr 1fr', 'gap': '16px', 'marginBottom': '16px'}, children=[
            html.Div(dcc.Graph(id='hourly-fare'),     style={'backgroundColor': 'white', 'borderRadius': '8px', 'padding': '8px', 'boxShadow': '0 1px 4px rgba(0,0,0,0.1)'}),
            html.Div(dcc.Graph(id='passenger-dist'),  style={'backgroundColor': 'white', 'borderRadius': '8px', 'padding': '8px', 'boxShadow': '0 1px 4px rgba(0,0,0,0.1)'}),
        ]),

        dcc.Store(id='data-store'),
        dcc.Interval(id='init', interval=500, max_intervals=1),
    ]
)


def kpi_card(label, value, color):
    return html.Div(style={
        'backgroundColor': 'white', 'borderRadius': '8px', 'padding': '16px 24px',
        'boxShadow': '0 1px 4px rgba(0,0,0,0.1)', 'borderLeft': f'4px solid {color}',
        'flex': '1', 'minWidth': '160px'
    }, children=[
        html.P(label, style={'margin': '0', 'color': '#7f8c8d', 'fontSize': '13px'}),
        html.H3(value, style={'margin': '4px 0 0', 'color': '#2c3e50', 'fontSize': '22px'}),
    ])


@app.callback(Output('data-store', 'data'), Input('init', 'n_intervals'))
def load_data(_):
    hourly, daily, payments, locations, passengers = load_all()
    return {
        'hourly':     hourly.to_json(orient='split'),
        'daily':      daily.to_json(orient='split', date_format='iso'),
        'payments':   payments.to_json(orient='split'),
        'locations':  locations.to_json(orient='split'),
        'passengers': passengers.to_json(orient='split'),
    }


@app.callback(
    Output('kpis', 'children'),
    Output('daily-revenue', 'figure'),
    Output('hourly-trips', 'figure'),
    Output('payment-tips', 'figure'),
    Output('top-locations', 'figure'),
    Output('hourly-fare', 'figure'),
    Output('passenger-dist', 'figure'),
    Input('data-store', 'data'),
)
def update(data):
    if not data:
        empty = go.Figure()
        return [], empty, empty, empty, empty, empty, empty

    hourly     = pd.read_json(data['hourly'],     orient='split')
    daily      = pd.read_json(data['daily'],      orient='split')
    payments   = pd.read_json(data['payments'],   orient='split')
    locations  = pd.read_json(data['locations'],  orient='split')
    passengers = pd.read_json(data['passengers'], orient='split')

    if daily.empty:
        empty = go.Figure().update_layout(title='Run the pipeline first!')
        return [], empty, empty, empty, empty, empty, empty

    # KPIs
    total_trips   = int(daily['trip_count'].sum())
    total_revenue = daily['total_revenue'].sum()
    avg_fare      = daily['avg_fare'].mean()
    avg_distance  = daily['avg_distance'].mean()

    kpis = [
        kpi_card("🚕 Total Trips",    f"{total_trips:,}",          '#e74c3c'),
        kpi_card("💰 Total Revenue",  f"${total_revenue:,.0f}",    '#2ecc71'),
        kpi_card("🧾 Avg Fare",       f"${avg_fare:.2f}",          '#3498db'),
        kpi_card("📏 Avg Distance",   f"{avg_distance:.2f} mi",    '#9b59b6'),
        kpi_card("📅 Days Covered",   str(len(daily)),             '#f39c12'),
    ]

    # Daily revenue line chart
    daily_fig = px.line(
        daily.sort_values('pickup_date'),
        x='pickup_date', y='total_revenue',
        title='💰 Daily Revenue',
        labels={'pickup_date': 'Date', 'total_revenue': 'Revenue ($)'}
    )
    daily_fig.update_traces(line_color='#2ecc71')
    daily_fig.update_layout(plot_bgcolor='white', paper_bgcolor='white')

    # Hourly trip volume bar chart
    hourly_trips_fig = px.bar(
        hourly, x='pickup_hour', y='trip_count',
        title='🕐 Trip Volume by Hour of Day',
        labels={'pickup_hour': 'Hour', 'trip_count': 'Trips'},
        color='trip_count', color_continuous_scale='Reds'
    )
    hourly_trips_fig.update_layout(plot_bgcolor='white', paper_bgcolor='white')

    # Payment type tip comparison
    pay_clean = payments[payments['payment_label'].notna()].copy()
    payment_fig = px.bar(
        pay_clean, x='payment_label', y='avg_tip_pct',
        title='💳 Average Tip % by Payment Type',
        labels={'payment_label': 'Payment Type', 'avg_tip_pct': 'Avg Tip (%)'},
        color='avg_tip_pct', color_continuous_scale='Blues'
    )
    payment_fig.update_layout(plot_bgcolor='white', paper_bgcolor='white')

    # Top 15 pickup locations
    top_locs = locations.head(15).copy()
    top_locs['location_id_str'] = top_locs['pickup_location_id'].astype(str)
    locations_fig = px.bar(
        top_locs, x='location_id_str', y='trip_count',
        title='📍 Top 15 Busiest Pickup Zones',
        labels={'location_id_str': 'Zone ID', 'trip_count': 'Trips'},
        color='trip_count', color_continuous_scale='Oranges'
    )
    locations_fig.update_layout(plot_bgcolor='white', paper_bgcolor='white')

    # Avg fare by hour
    fare_fig = px.line(
        hourly, x='pickup_hour', y='avg_fare',
        title='🧾 Average Fare by Hour of Day',
        labels={'pickup_hour': 'Hour', 'avg_fare': 'Avg Fare ($)'},
        markers=True
    )
    fare_fig.update_traces(line_color='#3498db')
    fare_fig.update_layout(plot_bgcolor='white', paper_bgcolor='white')

    # Passenger distribution
    passenger_fig = px.bar(
        passengers, x='passenger_count', y='trip_count',
        title='👥 Trips by Passenger Count',
        labels={'passenger_count': 'Passengers', 'trip_count': 'Trips'},
        color='avg_fare', color_continuous_scale='Purples'
    )
    passenger_fig.update_layout(plot_bgcolor='white', paper_bgcolor='white')

    return kpis, daily_fig, hourly_trips_fig, payment_fig, locations_fig, fare_fig, passenger_fig


if __name__ == '__main__':
    app.run(debug=True, host='0.0.0.0', port=8050)

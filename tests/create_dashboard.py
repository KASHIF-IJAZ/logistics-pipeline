"""
Logistics Pipeline — KPI Dashboard
Reads from PostgreSQL gold layer (dbt marts) and generates
a professional HTML dashboard with Chart.js visualizations.
"""
import psycopg2
import json
import os
from pathlib import Path
from datetime import datetime
from dotenv import load_dotenv

load_dotenv()

OUT_PATH = Path(__file__).parent.parent / "data" / "dashboard.html"

def get_connection():
    return psycopg2.connect(
        host=os.getenv("PG_HOST"),
        port=os.getenv("PG_PORT"),
        dbname=os.getenv("PG_DB"),
        user=os.getenv("PG_USER"),
        password=os.getenv("PG_PASSWORD")
    )

con = get_connection()
cur = con.cursor()

# ── KPI summary ────────────────────────────────────────────────
cur.execute("""
    SELECT
        COUNT(*)                                        AS total_shipments,
        SUM(CASE WHEN is_on_time THEN 1 ELSE 0 END)    AS on_time,
        ROUND(100.0 * SUM(CASE WHEN is_on_time
              THEN 1 ELSE 0 END) /
              NULLIF(COUNT(*), 0)::numeric, 1)          AS on_time_pct,
        ROUND(AVG(COALESCE(delay_days, 0))::numeric, 1) AS avg_delay,
        COUNT(DISTINCT carrier)                         AS carriers,
        COUNT(DISTINCT origin_city)                     AS cities
    FROM dbt_analytics_gold.mart_delivery_performance
""")
kpi = cur.fetchone()

# ── Carrier performance ────────────────────────────────────────
cur.execute("""
    SELECT carrier, total_shipments, on_time_pct,
           avg_cost_usd, avg_delay_days
    FROM dbt_analytics_gold.mart_carrier_performance
    ORDER BY on_time_pct DESC NULLS LAST
""")
carriers = cur.fetchall()

# ── Daily shipments trend ──────────────────────────────────────
cur.execute("""
    SELECT
        DATE_TRUNC('week', created_at)::date    AS week,
        COUNT(*)                                AS shipments,
        SUM(CASE WHEN is_on_time
                 THEN 1 ELSE 0 END)             AS on_time_count
    FROM dbt_analytics_gold.mart_delivery_performance
    GROUP BY DATE_TRUNC('week', created_at)
    ORDER BY week ASC
    LIMIT 12
""")
weekly = cur.fetchall()

# ── Warehouse utilization ──────────────────────────────────────
cur.execute("""
    SELECT warehouse_name, city, avg_utilization_pct,
           outbound_shipments, total_reorder_alerts
    FROM dbt_analytics_gold.mart_warehouse_kpis
    ORDER BY avg_utilization_pct DESC NULLS LAST
""")
warehouses = cur.fetchall()

# ── Cost by route type ─────────────────────────────────────────
cur.execute("""
    SELECT
        route_type,
        COUNT(*)                        AS shipments,
        ROUND(AVG(total_cost_usd)::numeric, 2) AS avg_cost,
        ROUND(SUM(total_cost_usd)::numeric, 2) AS total_cost
    FROM dbt_analytics_gold.mart_cost_analysis
    WHERE route_type IS NOT NULL
    GROUP BY route_type
    ORDER BY avg_cost DESC
""")
costs_by_route = cur.fetchall()

# ── Delivery outcome breakdown ─────────────────────────────────
cur.execute("""
    SELECT delivery_outcome, COUNT(*) AS count
    FROM dbt_analytics_gold.mart_delivery_performance
    GROUP BY delivery_outcome
    ORDER BY count DESC
""")
outcomes = cur.fetchall()

cur.close()
con.close()

# ── Build HTML ─────────────────────────────────────────────────
weekly_labels  = [str(r[0]) for r in weekly]
weekly_ships   = [int(r[1]) for r in weekly]
weekly_ontime  = [int(r[2]) for r in weekly]

carrier_names  = [r[0] for r in carriers]
carrier_ontime = [float(r[2] or 0) for r in carriers]
carrier_costs  = [float(r[3] or 0) for r in carriers]

wh_names  = [r[0].replace(" Distribution Center","").replace(" Fulfillment Center","") for r in warehouses]
wh_util   = [float(r[2] or 0) for r in warehouses]
wh_ships  = [int(r[3] or 0) for r in warehouses]

outcome_labels = [r[0] for r in outcomes]
outcome_counts = [int(r[1]) for r in outcomes]

route_labels = [r[0] for r in costs_by_route]
route_costs  = [float(r[2] or 0) for r in costs_by_route]

html = f"""<!DOCTYPE html>
<html lang="en">
<head>
<meta charset="UTF-8">
<title>Logistics Analytics Dashboard</title>
<script src="https://cdn.jsdelivr.net/npm/chart.js@4.4.0/dist/chart.umd.min.js"></script>
<style>
*{{box-sizing:border-box;margin:0;padding:0}}
body{{font-family:-apple-system,BlinkMacSystemFont,'Segoe UI',sans-serif;
     background:#0f1117;color:#e2e8f0;padding:24px}}
h1{{font-size:22px;font-weight:500;color:#f8fafc;margin-bottom:4px}}
.sub{{font-size:13px;color:#64748b;margin-bottom:24px}}
.kpi-grid{{display:grid;grid-template-columns:repeat(6,1fr);gap:12px;margin-bottom:24px}}
.kpi{{background:#1e2130;border:0.5px solid #2d3748;border-radius:12px;
      padding:16px;text-align:center}}
.kpi-val{{font-size:26px;font-weight:500;color:#60a5fa}}
.kpi-lbl{{font-size:11px;color:#64748b;margin-top:4px;
          text-transform:uppercase;letter-spacing:0.5px}}
.grid{{display:grid;grid-template-columns:1fr 1fr;gap:16px;margin-bottom:16px}}
.card{{background:#1e2130;border:0.5px solid #2d3748;border-radius:12px;padding:20px}}
.card h2{{font-size:13px;font-weight:500;color:#94a3b8;margin-bottom:16px;
          text-transform:uppercase;letter-spacing:0.5px}}
.full{{grid-column:1/-1}}
table{{width:100%;border-collapse:collapse;font-size:13px}}
th{{text-align:left;padding:8px 12px;color:#64748b;font-weight:500;
    border-bottom:0.5px solid #2d3748;font-size:11px;text-transform:uppercase}}
td{{padding:8px 12px;border-bottom:0.5px solid #1a1f2e}}
tr:last-child td{{border-bottom:none}}
.good{{color:#34d399}}.warn{{color:#fb923c}}.bad{{color:#f87171}}
</style>
</head>
<body>

<h1>Logistics Supply Chain Analytics</h1>
<p class="sub">Generated {datetime.now().strftime('%Y-%m-%d %H:%M:%S')} &nbsp;·&nbsp;
   Python · dbt · PostgreSQL · AWS Glue · Apache Airflow</p>

<div class="kpi-grid">
  <div class="kpi">
    <div class="kpi-val">{int(kpi[0]):,}</div>
    <div class="kpi-lbl">Total Shipments</div>
  </div>
  <div class="kpi">
    <div class="kpi-val">{int(kpi[1]):,}</div>
    <div class="kpi-lbl">On-Time Deliveries</div>
  </div>
  <div class="kpi">
    <div class="kpi-val">{float(kpi[2] or 0):.1f}%</div>
    <div class="kpi-lbl">On-Time Rate</div>
  </div>
  <div class="kpi">
    <div class="kpi-val">{float(kpi[3] or 0):.1f}d</div>
    <div class="kpi-lbl">Avg Delay</div>
  </div>
  <div class="kpi">
    <div class="kpi-val">{int(kpi[4])}</div>
    <div class="kpi-lbl">Carriers</div>
  </div>
  <div class="kpi">
    <div class="kpi-val">{int(kpi[5])}</div>
    <div class="kpi-lbl">Cities Served</div>
  </div>
</div>

<div class="grid">

  <div class="card full">
    <h2>Weekly Shipment Volume & On-Time Performance</h2>
    <canvas id="weeklyChart" height="60"></canvas>
  </div>

  <div class="card">
    <h2>Carrier On-Time Rate (%)</h2>
    <canvas id="carrierChart" height="200"></canvas>
  </div>

  <div class="card">
    <h2>Delivery Outcome Breakdown</h2>
    <canvas id="outcomeChart" height="200"></canvas>
  </div>

  <div class="card">
    <h2>Average Cost by Route Type (USD)</h2>
    <canvas id="routeCostChart" height="200"></canvas>
  </div>

  <div class="card">
    <h2>Warehouse Utilization (%)</h2>
    <canvas id="warehouseChart" height="200"></canvas>
  </div>

  <div class="card full">
    <h2>Carrier Performance Summary</h2>
    <table>
      <thead>
        <tr>
          <th>Carrier</th>
          <th>Vehicle Type</th>
          <th>Shipments</th>
          <th>On-Time %</th>
          <th>Avg Cost</th>
          <th>Avg Delay (days)</th>
        </tr>
      </thead>
      <tbody>
        {''.join(f"""
        <tr>
          <td style="font-weight:500;color:#f1f5f9">{r[0]}</td>
          <td style="color:#94a3b8">{r[1] if len(r) > 5 else '-'}</td>
          <td>{int(r[1]):,}</td>
          <td class="{'good' if float(r[2] or 0) >= 90 else 'warn' if float(r[2] or 0) >= 75 else 'bad'}">{float(r[2] or 0):.1f}%</td>
          <td>${float(r[3] or 0):,.2f}</td>
          <td class="{'good' if float(r[4] or 0) <= 1 else 'warn' if float(r[4] or 0) <= 3 else 'bad'}">{float(r[4] or 0):.1f}</td>
        </tr>""" for r in carriers)}
      </tbody>
    </table>
  </div>

  <div class="card full">
    <h2>Warehouse Performance</h2>
    <table>
      <thead>
        <tr>
          <th>Warehouse</th>
          <th>City</th>
          <th>Utilization</th>
          <th>Outbound Shipments</th>
          <th>Reorder Alerts</th>
        </tr>
      </thead>
      <tbody>
        {''.join(f"""
        <tr>
          <td style="font-weight:500;color:#f1f5f9">{r[0]}</td>
          <td style="color:#94a3b8">{r[1]}</td>
          <td class="{'bad' if float(r[2] or 0) >= 90 else 'warn' if float(r[2] or 0) >= 75 else 'good'}">{float(r[2] or 0):.1f}%</td>
          <td>{int(r[3] or 0):,}</td>
          <td class="{'bad' if int(r[4] or 0) > 10 else 'warn' if int(r[4] or 0) > 5 else 'good'}">{int(r[4] or 0)}</td>
        </tr>""" for r in warehouses)}
      </tbody>
    </table>
  </div>

</div>

<script>
const weeklyLabels = {json.dumps(weekly_labels)};
const weeklyShips  = {json.dumps(weekly_ships)};
const weeklyOntime = {json.dumps(weekly_ontime)};

new Chart(document.getElementById('weeklyChart'), {{
  type: 'line',
  data: {{
    labels: weeklyLabels,
    datasets: [
      {{label:'Total Shipments', data:weeklyShips,
        borderColor:'#60a5fa',backgroundColor:'#60a5fa22',
        fill:true,tension:0.4,pointRadius:3}},
      {{label:'On-Time', data:weeklyOntime,
        borderColor:'#34d399',backgroundColor:'transparent',
        tension:0.4,pointRadius:3}}
    ]
  }},
  options:{{responsive:true,
    plugins:{{legend:{{labels:{{color:'#94a3b8',font:{{size:12}}}}}}}},
    scales:{{
      x:{{ticks:{{color:'#64748b',maxTicksLimit:8}},grid:{{color:'#1e293b'}}}},
      y:{{ticks:{{color:'#64748b'}},grid:{{color:'#1e293b'}}}}
    }}
  }}
}});

new Chart(document.getElementById('carrierChart'), {{
  type: 'bar',
  data: {{
    labels: {json.dumps(carrier_names)},
    datasets: [{{
      label:'On-Time %',
      data: {json.dumps(carrier_ontime)},
      backgroundColor:'#7c3aed88',
      borderColor:'#7c3aed',
      borderWidth:1,borderRadius:4
    }}]
  }},
  options:{{responsive:true,
    plugins:{{legend:{{display:false}}}},
    scales:{{
      x:{{ticks:{{color:'#94a3b8',font:{{size:11}}}},grid:{{color:'#1e293b'}}}},
      y:{{min:0,max:100,ticks:{{color:'#64748b'}},grid:{{color:'#1e293b'}}}}
    }}
  }}
}});

new Chart(document.getElementById('outcomeChart'), {{
  type: 'doughnut',
  data: {{
    labels: {json.dumps(outcome_labels)},
    datasets: [{{
      data: {json.dumps(outcome_counts)},
      backgroundColor:['#34d399','#fb923c','#60a5fa','#f87171','#a78bfa'],
      borderWidth:0
    }}]
  }},
  options:{{responsive:true,
    plugins:{{legend:{{position:'right',
      labels:{{color:'#94a3b8',font:{{size:12}},padding:12}}}}}}
  }}
}});

new Chart(document.getElementById('routeCostChart'), {{
  type: 'bar',
  data: {{
    labels: {json.dumps(route_labels)},
    datasets: [{{
      label:'Avg Cost USD',
      data: {json.dumps(route_costs)},
      backgroundColor:'#0f6e5688',
      borderColor:'#0f6e56',
      borderWidth:1,borderRadius:4
    }}]
  }},
  options:{{responsive:true,
    plugins:{{legend:{{display:false}}}},
    scales:{{
      x:{{ticks:{{color:'#94a3b8'}},grid:{{color:'#1e293b'}}}},
      y:{{ticks:{{color:'#64748b'}},grid:{{color:'#1e293b'}}}}
    }}
  }}
}});

new Chart(document.getElementById('warehouseChart'), {{
  type: 'bar',
  data: {{
    labels: {json.dumps(wh_names)},
    datasets: [{{
      label:'Utilization %',
      data: {json.dumps(wh_util)},
      backgroundColor:'#854f0b88',
      borderColor:'#854f0b',
      borderWidth:1,borderRadius:4
    }}]
  }},
  options:{{responsive:true,indexAxis:'y',
    plugins:{{legend:{{display:false}}}},
    scales:{{
      x:{{min:0,max:100,ticks:{{color:'#64748b'}},grid:{{color:'#1e293b'}}}},
      y:{{ticks:{{color:'#94a3b8',font:{{size:11}}}},grid:{{color:'#1e293b'}}}}
    }}
  }}
}});
</script>
</body>
</html>"""

OUT_PATH.parent.mkdir(parents=True, exist_ok=True)
OUT_PATH.write_text(html, encoding="utf-8")
print(f"Dashboard created: {OUT_PATH}")
print(f"Open: file:///{str(OUT_PATH).replace(chr(92), '/')}")
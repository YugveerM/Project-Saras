#!/usr/bin/env python3
"""
Analytical Dashboard Generator & Web Server
Track A - Geospatial Earthquake & Weather Alerts Pipeline

Generates an interactive, zero-dependency HTML dashboard populated directly
from the Gold Layer Star Schema fact and dimension tables.
Supports direct browser viewing or local HTTP serving.
"""

import argparse
import datetime
import http.server
import json
import os
import socketserver
import sqlite3
import sys
import webbrowser
from typing import Any, Dict, List


def query_analytical_data(db_path: str) -> Dict[str, Any]:
    """Queries Gold Star Schema fact and dimension tables."""
    if not os.path.exists(db_path):
        raise FileNotFoundError(f"Database {db_path} not found. Run load_normalized.py and transform_star.py first.")

    conn = sqlite3.connect(db_path)
    conn.row_factory = sqlite3.Row
    cursor = conn.cursor()

    # 1. Fact rows joined with conformed dimensions
    fact_query = """
    SELECT
        f.earthquake_id,
        d.full_date,
        t.hour_24 || ':' || SUBSTR('0' || t.minute, -2) AS time_utc,
        l.place_description,
        l.country_or_state,
        l.latitude,
        l.longitude,
        l.latitude_band,
        l.elevation_tier,
        s.network_name,
        sev.alert_level,
        sev.magnitude_category,
        sev.tsunami_hazard_level,
        f.magnitude,
        f.depth_km,
        f.significance,
        f.felt_reports,
        f.tsunami_flag,
        w.condition_name,
        w.severity_tier AS weather_severity,
        f.temperature_2m_c,
        f.apparent_temperature_c,
        f.relative_humidity_pct,
        f.precipitation_mm,
        f.wind_speed_10m_kmh,
        f.surface_pressure_hpa,
        f.seismic_energy_joules
    FROM fact_earthquake_weather_events f
    JOIN dim_date d ON f.date_key = d.date_key
    JOIN dim_time t ON f.time_key = t.time_key
    JOIN dim_location l ON f.location_key = l.location_key
    JOIN dim_source s ON f.source_key = s.source_key
    JOIN dim_weather_condition w ON f.weather_condition_key = w.weather_condition_key
    JOIN dim_alert_severity sev ON f.severity_key = sev.severity_key
    ORDER BY f.magnitude DESC;
    """
    cursor.execute(fact_query)
    facts = [dict(r) for r in cursor.fetchall()]

    # 2. Regional summary view
    cursor.execute("SELECT * FROM v_regional_seismic_weather_summary ORDER BY total_events DESC;")
    regional = [dict(r) for r in cursor.fetchall()]

    # 3. High significance view
    cursor.execute("SELECT * FROM v_high_significance_events;")
    high_sig = [dict(r) for r in cursor.fetchall()]

    conn.close()

    # Compute high-level KPI aggregations
    total_events = len(facts)
    max_mag = max([r["magnitude"] for r in facts]) if facts else 0.0
    avg_mag = round(sum([r["magnitude"] for r in facts]) / max(total_events, 1), 2)
    avg_depth = round(sum([r["depth_km"] for r in facts]) / max(total_events, 1), 2)
    total_energy = sum([r["seismic_energy_joules"] for r in facts]) if facts else 0.0
    tsunami_alerts = sum([r["tsunami_flag"] for r in facts]) if facts else 0
    valid_temps = [r["temperature_2m_c"] for r in facts if r["temperature_2m_c"] is not None]
    avg_temp = round(sum(valid_temps) / max(len(valid_temps), 1), 1) if valid_temps else 0.0

    return {
        "generated_at": datetime.datetime.now(datetime.timezone.utc).strftime("%Y-%m-%d %H:%M:%S UTC"),
        "kpis": {
            "total_events": total_events,
            "max_magnitude": max_mag,
            "avg_magnitude": avg_mag,
            "avg_depth_km": avg_depth,
            "total_energy_joules": f"{total_energy:.2e}",
            "tsunami_alerts": tsunami_alerts,
            "avg_temp_c": avg_temp
        },
        "facts": facts,
        "regional_summary": regional,
        "high_significance": high_sig
    }


def generate_dashboard_html(data: Dict[str, Any]) -> str:
    """Generates standalone HTML dashboard with Tailwind styling and interactive controls."""
    data_json = json.dumps(data)

    html = f"""<!DOCTYPE html>
<html lang="en">
<head>
  <meta charset="UTF-8">
  <meta name="viewport" content="width=device-width, initial-scale=1.0">
  <title>Earthquake & Weather Alerts - Analytical Dashboard</title>
  <script src="https://www.gstatic.com/antigravity/web/dev/tailwindcss.min.js"></script>
  <style>
    :root {{
      --bg: #0f172a;
      --card-bg: #1e293b;
      --border: #334155;
      --accent: #38bdf8;
      --text-main: #f8fafc;
      --text-muted: #94a3b8;
    }}
    body {{
      background-color: var(--bg);
      color: var(--text-main);
      font-family: -apple-system, BlinkMacSystemFont, "Segoe UI", Roboto, Helvetica, Arial, sans-serif;
    }}
    .metric-card {{
      background: linear-gradient(135deg, rgba(30, 41, 59, 0.9) 0%, rgba(15, 23, 42, 0.9) 100%);
      border: 1px solid var(--border);
    }}
  </style>
</head>
<body class="p-4 md:p-6 antialiased">
  <div class="max-w-7xl mx-auto space-y-6">

    <!-- Header Section -->
    <header class="flex flex-col md:flex-row md:items-center justify-between gap-4 pb-4 border-b border-slate-700">
      <div>
        <div class="flex items-center gap-2">
          <span class="inline-flex items-center px-2.5 py-0.5 rounded-full text-xs font-semibold bg-sky-500/10 text-sky-400 border border-sky-500/20">
            Track A &bull; Geospatial Medallion Pipeline
          </span>
          <span class="inline-flex items-center px-2.5 py-0.5 rounded-full text-xs font-semibold bg-emerald-500/10 text-emerald-400 border border-emerald-500/20">
            Gold Reporting Layer
          </span>
        </div>
        <h1 class="text-2xl md:text-3xl font-extrabold tracking-tight mt-1 text-slate-100">
          Earthquake & Weather Alerts Analytics
        </h1>
        <p class="text-xs md:text-sm text-slate-400 mt-0.5">
          Real-time cross-sectional analytics joining USGS seismic hazards with Open-Meteo atmospheric metrics
        </p>
      </div>
      <div class="text-right text-xs text-slate-400">
        <div>Generated: <span class="text-slate-200 font-mono" id="ts-field">{data["generated_at"]}</span></div>
<div>Data Engine: <span class="text-sky-400 font-medium">SQLite 3NF + Star Schema</span></div>
      </div>
    </header>

    <!-- Top KPI Metric Cards -->
    <div class="grid grid-cols-2 sm:grid-cols-3 lg:grid-cols-6 gap-3">
      <div class="metric-card rounded-xl p-3.5 shadow-sm">
        <div class="text-xs font-medium text-slate-400">Total Events</div>
        <div class="text-2xl font-bold text-sky-400 mt-1" id="kpi-total">{data["kpis"]["total_events"]}</div>
        <div class="text-[11px] text-slate-500 mt-0.5">Active USGS records</div>
      </div>
      <div class="metric-card rounded-xl p-3.5 shadow-sm">
        <div class="text-xs font-medium text-slate-400">Max Magnitude</div>
        <div class="text-2xl font-bold text-amber-400 mt-1" id="kpi-max-mag">{data["kpis"]["max_magnitude"]} M</div>
        <div class="text-[11px] text-slate-500 mt-0.5">Peak Richter scale</div>
      </div>
      <div class="metric-card rounded-xl p-3.5 shadow-sm">
        <div class="text-xs font-medium text-slate-400">Avg Magnitude</div>
        <div class="text-2xl font-bold text-emerald-400 mt-1">{data["kpis"]["avg_magnitude"]} M</div>
        <div class="text-[11px] text-slate-500 mt-0.5">Mean seismic intensity</div>
      </div>
      <div class="metric-card rounded-xl p-3.5 shadow-sm">
        <div class="text-xs font-medium text-slate-400">Avg Hypocenter Depth</div>
        <div class="text-2xl font-bold text-indigo-400 mt-1">{data["kpis"]["avg_depth_km"]} <span class="text-xs font-normal">km</span></div>
        <div class="text-[11px] text-slate-500 mt-0.5">Subsurface depth</div>
      </div>
      <div class="metric-card rounded-xl p-3.5 shadow-sm">
        <div class="text-xs font-medium text-slate-400">Seismic Energy</div>
        <div class="text-2xl font-bold text-rose-400 mt-1">{data["kpis"]["total_energy_joules"]} <span class="text-xs font-normal">J</span></div>
        <div class="text-[11px] text-slate-500 mt-0.5">Gutenberg-Richter</div>
      </div>
      <div class="metric-card rounded-xl p-3.5 shadow-sm">
        <div class="text-xs font-medium text-slate-400">Avg Surface Temp</div>
        <div class="text-2xl font-bold text-teal-400 mt-1">{data["kpis"]["avg_temp_c"]} °C</div>
        <div class="text-[11px] text-slate-500 mt-0.5">Open-Meteo local</div>
      </div>
    </div>

    <!-- Visual Charts Row -->
    <div class="grid grid-cols-1 lg:grid-cols-3 gap-4">
      
      <!-- Chart 1: Regional Seismic Activity Breakdown -->
      <div class="metric-card rounded-xl p-4 border border-slate-700/80">
        <h3 class="text-sm font-semibold text-slate-200 flex items-center justify-between">
          <span>Regional Event Distribution</span>
          <span class="text-xs text-slate-400 font-normal">Events by Region</span>
        </h3>
        <div class="mt-4 space-y-3" id="regional-bars">
          <!-- Populated by JS -->
        </div>
      </div>

      <!-- Chart 2: Magnitude Category Breakdown -->
      <div class="metric-card rounded-xl p-4 border border-slate-700/80">
        <h3 class="text-sm font-semibold text-slate-200 flex items-center justify-between">
          <span>Magnitude Tiers</span>
          <span class="text-xs text-slate-400 font-normal">Geological Scale</span>
        </h3>
        <div class="mt-4 space-y-3" id="mag-bars">
          <!-- Populated by JS -->
        </div>
      </div>

      <!-- Chart 3: Simultaneous Weather Conditions -->
      <div class="metric-card rounded-xl p-4 border border-slate-700/80">
        <h3 class="text-sm font-semibold text-slate-200 flex items-center justify-between">
          <span>Correlated Weather Conditions</span>
          <span class="text-xs text-slate-400 font-normal">WMO Weather Codes</span>
        </h3>
        <div class="mt-4 space-y-3" id="weather-bars">
          <!-- Populated by JS -->
        </div>
      </div>

    </div>

    <!-- Analytical Data Table & Filter Controls -->
    <div class="metric-card rounded-xl p-4 border border-slate-700/80 space-y-3">
      <div class="flex flex-col sm:flex-row sm:items-center justify-between gap-3 pb-2 border-b border-slate-700/60">
        <div>
          <h2 class="text-base font-bold text-slate-100">Gold Fact Table: Seismic & Weather Events</h2>
          <p class="text-xs text-slate-400">Conformed dimensional view joining USGS epicenters with Open-Meteo surface observations</p>
        </div>
        <div class="flex items-center gap-2">
          <input
            id="search-input"
            type="text"
            aria-label="Search earthquake events"
            title="Search earthquake events"
            placeholder="Search region, location, weather..."
            class="bg-slate-900 border border-slate-700 rounded-lg px-3 py-1.5 text-xs text-slate-200 placeholder-slate-500 focus:outline-none focus:border-sky-500"
          />
          <select
            id="filter-category"
            aria-label="Filter by magnitude category"
            title="Filter by magnitude category"
            class="bg-slate-900 border border-slate-700 rounded-lg px-3 py-1.5 text-xs text-slate-200 focus:outline-none focus:border-sky-500"
          >
            <option value="ALL">All Magnitudes</option>
            <option value="Micro">Micro (<2.0)</option>
            <option value="Minor">Minor (2.0-3.9)</option>
            <option value="Light">Light (4.0-4.9)</option>
            <option value="Moderate">Moderate (5.0-5.9)</option>
          </select>
        </div>
      </div>

      <div class="overflow-x-auto max-h-96">
        <table class="w-full text-left text-xs text-slate-300">
          <thead class="text-[11px] uppercase tracking-wider bg-slate-800/80 text-slate-400 sticky top-0">
            <tr>
              <th class="py-2.5 px-3">Event ID</th>
              <th class="py-2.5 px-3">Date/Time (UTC)</th>
              <th class="py-2.5 px-3">Location & Region</th>
              <th class="py-2.5 px-3 text-right">Magnitude</th>
              <th class="py-2.5 px-3 text-right">Depth (km)</th>
              <th class="py-2.5 px-3">Weather Condition</th>
              <th class="py-2.5 px-3 text-right">Temp (°C)</th>
              <th class="py-2.5 px-3 text-right">Wind (km/h)</th>
              <th class="py-2.5 px-3 text-right">Seismic Energy (J)</th>
            </tr>
          </thead>
          <tbody id="table-body" class="divide-y divide-slate-800">
            <!-- Populated by JS -->
          </tbody>
        </table>
      </div>
      <div class="text-[11px] text-slate-500 flex justify-between items-center pt-2">
        <span id="record-count-indicator">Showing records...</span>
        <span>Storage Engine: <strong>Medallion Architecture Design</strong></span>
      </div>
    </div>

    <!-- SQL Reporting Queries Reference Box -->
    <div class="metric-card rounded-xl p-4 border border-slate-700/80">
      <h3 class="text-sm font-semibold text-slate-200">Analytical SQL Queries (Reporting Layer Reference)</h3>
      <p class="text-xs text-slate-400 mt-0.5">Use these views in Databricks SQL Dashboards, Power BI, Tableau, or CLI:</p>
      
      <div class="grid grid-cols-1 md:grid-cols-2 gap-4 mt-3">
        <div class="bg-slate-950 p-3 rounded-lg border border-slate-800 font-mono text-[11px] text-slate-300 overflow-x-auto">
          <div class="text-sky-400 font-bold mb-1">// View 1: Regional Seismic & Weather Summary</div>
          <code>SELECT region, year, month_name,<br>
  COUNT(event_fact_id) AS total_events,<br>
  ROUND(AVG(magnitude), 2) AS avg_magnitude,<br>
  ROUND(AVG(temperature_2m_c), 1) AS avg_temperature_c<br>
FROM fact_earthquake_weather_events f<br>
JOIN dim_location l ON f.location_key = l.location_key<br>
GROUP BY region;</code>
        </div>
        <div class="bg-slate-950 p-3 rounded-lg border border-slate-800 font-mono text-[11px] text-slate-300 overflow-x-auto">
          <div class="text-amber-400 font-bold mb-1">// View 2: High Significance Alerts Monitor</div>
          <code>SELECT earthquake_id, place_description,<br>
  magnitude, significance, weather_condition,<br>
  temperature_2m_c, wind_speed_10m_kmh<br>
FROM v_high_significance_events<br>
WHERE significance &gt;= 100 OR magnitude &gt;= 2.5<br>
ORDER BY significance DESC;</code>
        </div>
      </div>
    </div>

  </div>

  <script>
    const data = {data_json};
    const facts = data.facts || [];

    // Helper: Badge colors
    function getMagBadge(mag) {{
      if (mag >= 5.0) return '<span class="px-2 py-0.5 rounded text-[10px] font-bold bg-rose-500/20 text-rose-300 border border-rose-500/30">' + mag.toFixed(1) + '</span>';
      if (mag >= 3.0) return '<span class="px-2 py-0.5 rounded text-[10px] font-bold bg-amber-500/20 text-amber-300 border border-amber-500/30">' + mag.toFixed(1) + '</span>';
      return '<span class="px-2 py-0.5 rounded text-[10px] font-bold bg-emerald-500/20 text-emerald-300 border border-emerald-500/30">' + mag.toFixed(1) + '</span>';
    }}

    // Populate Regional Bar Distribution
    function renderRegional() {{
      const container = document.getElementById('regional-bars');
      container.innerHTML = '';
      const summary = data.regional_summary || [];
      const maxCount = Math.max(...summary.map(s => s.total_events), 1);

      summary.slice(0, 5).forEach(s => {{
        const pct = Math.round((s.total_events / maxCount) * 100);
        container.innerHTML += `
          <div>
            <div class="flex justify-between text-xs text-slate-300 mb-1">
              <span class="font-medium">${{s.region || 'Offshore'}}</span>
              <span class="text-slate-400">${{s.total_events}} events (avg ${{s.avg_magnitude}}M, ${{s.avg_temperature_c || 'N/A'}}°C)</span>
            </div>
            <div class="w-full bg-slate-800 rounded-full h-2">
              <div class="bg-sky-500 h-2 rounded-full" style="width: ${{pct}}%"></div>
            </div>
          </div>
        `;
      }});
    }}

    // Populate Magnitude Breakdown
    function renderMagTiers() {{
      const container = document.getElementById('mag-bars');
      container.innerHTML = '';
      const counts = {{}};
      facts.forEach(f => {{
        const cat = f.magnitude_category.split(' ')[0];
        counts[cat] = (counts[cat] || 0) + 1;
      }});

      const total = facts.length || 1;
      const tiers = [
        {{ label: 'Micro (<2.0)', key: 'Micro', color: 'bg-emerald-500' }},
        {{ label: 'Minor (2.0-3.9)', key: 'Minor', color: 'bg-teal-500' }},
        {{ label: 'Light (4.0-4.9)', key: 'Light', color: 'bg-amber-500' }},
        {{ label: 'Moderate (5.0-5.9)', key: 'Moderate', color: 'bg-orange-500' }},
        {{ label: 'Strong / Major (6.0+)', key: 'Strong', color: 'bg-rose-500' }}
      ];

      tiers.forEach(t => {{
        const count = counts[t.key] || 0;
        const pct = Math.round((count / total) * 100);
        container.innerHTML += `
          <div>
            <div class="flex justify-between text-xs text-slate-300 mb-1">
              <span class="font-medium">${{t.label}}</span>
              <span class="text-slate-400">${{count}} (${{pct}}%)</span>
            </div>
            <div class="w-full bg-slate-800 rounded-full h-2">
              <div class="${{t.color}} h-2 rounded-full" style="width: ${{pct}}%"></div>
            </div>
          </div>
        `;
      }});
    }}

    // Populate Weather Conditions
    function renderWeather() {{
      const container = document.getElementById('weather-bars');
      container.innerHTML = '';
      const counts = {{}};
      facts.forEach(f => {{
        const cond = f.condition_name || 'Clear';
        counts[cond] = (counts[cond] || 0) + 1;
      }});

      const total = facts.length || 1;
      Object.keys(counts).slice(0, 5).forEach(cond => {{
        const count = counts[cond];
        const pct = Math.round((count / total) * 100);
        container.innerHTML += `
          <div>
            <div class="flex justify-between text-xs text-slate-300 mb-1">
              <span class="font-medium">${{cond}}</span>
              <span class="text-slate-400">${{count}} locations (${{pct}}%)</span>
            </div>
            <div class="w-full bg-slate-800 rounded-full h-2">
              <div class="bg-indigo-500 h-2 rounded-full" style="width: ${{pct}}%"></div>
            </div>
          </div>
        `;
      }});
    }}

    // Render Table
    function renderTable() {{
      const search = (document.getElementById('search-input').value || '').toLowerCase();
      const filterCat = document.getElementById('filter-category').value;
      const tbody = document.getElementById('table-body');
      tbody.innerHTML = '';

      const filtered = facts.filter(f => {{
        const matchesSearch = !search || 
          f.earthquake_id.toLowerCase().includes(search) ||
          f.place_description.toLowerCase().includes(search) ||
          f.country_or_state.toLowerCase().includes(search) ||
          (f.condition_name && f.condition_name.toLowerCase().includes(search));
        
        const matchesCat = (filterCat === 'ALL') || f.magnitude_category.includes(filterCat);
        return matchesSearch && matchesCat;
      }});

      filtered.forEach(f => {{
        const temp = f.temperature_2m_c !== null ? `${{f.temperature_2m_c}} °C` : 'N/A';
        const wind = f.wind_speed_10m_kmh !== null ? `${{f.wind_speed_10m_kmh}} km/h` : 'N/A';
        const energy = f.seismic_energy_joules ? Number(f.seismic_energy_joules).toExponential(2) : '0';

        tbody.innerHTML += `
          <tr class="hover:bg-slate-800/50 transition">
            <td class="py-2 px-3 font-mono text-sky-400">${{f.earthquake_id}}</td>
            <td class="py-2 px-3 text-slate-400">${{f.full_date}} ${{f.time_utc}}</td>
            <td class="py-2 px-3">
              <div class="font-medium text-slate-200">${{f.place_description}}</div>
              <div class="text-[10px] text-slate-500">${{f.country_or_state}} &bull; ${{f.latitude_band}} zone</div>
            </td>
            <td class="py-2 px-3 text-right">${{getMagBadge(f.magnitude)}}</td>
            <td class="py-2 px-3 text-right font-mono text-slate-400">${{f.depth_km.toFixed(1)}}</td>
            <td class="py-2 px-3">
              <span class="inline-flex items-center gap-1.5">
                <span class="w-1.5 h-1.5 rounded-full bg-sky-400"></span>
                <span>${{f.condition_name || 'Clear'}}</span>
              </span>
            </td>
            <td class="py-2 px-3 text-right font-mono ${{f.temperature_2m_c < 0 ? 'text-cyan-400' : 'text-slate-300'}}">${{temp}}</td>
            <td class="py-2 px-3 text-right font-mono text-slate-400">${{wind}}</td>
            <td class="py-2 px-3 text-right font-mono text-rose-400">${{energy}}</td>
          </tr>
        `;
      }});

      document.getElementById('record-count-indicator').textContent = `Displaying ${{filtered.length}} of ${{facts.length}} total events`;
    }}

    // Event listeners
    document.getElementById('search-input').addEventListener('input', renderTable);
    document.getElementById('filter-category').addEventListener('change', renderTable);

    // Initial render
    renderRegional();
    renderMagTiers();
    renderWeather();
    renderTable();
  </script>
</body>
</html>
"""
    return html


def save_and_serve(db_path: str = "data/normalized_earthquakes.db", output_file: str = "docs/dashboard.html", serve: bool = False, port: int = 8050):
    """Queries database, generates the HTML file, and optionally serves locally."""
    data = query_analytical_data(db_path)
    html_content = generate_dashboard_html(data)

    os.makedirs(os.path.dirname(os.path.abspath(output_file)), exist_ok=True)
    with open(output_file, "w", encoding="utf-8") as f:
        f.write(html_content)

    print(f"Analytical Dashboard generated successfully at: {output_file}")

    # Also save to artifact directory for embedded viewing if available
    artifact_path = "/Users/arnavgupta/.gemini/antigravity/brain/effd1983-24e1-48ba-8030-b812e6e2b875/analytical_dashboard.html"
    try:
        os.makedirs(os.path.dirname(artifact_path), exist_ok=True)
        with open(artifact_path, "w", encoding="utf-8") as f:
            f.write(html_content)
        print(f"Artifact copy updated at: {artifact_path}")
    except Exception as e:
        pass

    if serve:
        class QuietHandler(http.server.SimpleHTTPRequestHandler):
            def log_message(self, format, *args):
                pass  # quiet stdout logging

        os.chdir(os.path.dirname(os.path.abspath(output_file)))
        with socketserver.TCPServer(("", port), QuietHandler) as httpd:
            print(f"\n=======================================================")
            print(f"Live Analytical Dashboard Server running at:")
            print(f"  http://localhost:{port}/dashboard.html")
            print(f"Press Ctrl+C to stop.")
            print(f"=======================================================\n")
            try:
                httpd.serve_forever()
            except KeyboardInterrupt:
                print("\nServer stopped.")


def main():
    parser = argparse.ArgumentParser(description="Generate and serve analytical dashboard.")
    parser.add_argument("--db-path", default="data/normalized_earthquakes.db", help="Path to database")
    parser.add_argument("--output", default="docs/dashboard.html", help="Path to output HTML")
    parser.add_argument("--serve", action="store_true", help="Start local web server on port 8050")
    parser.add_argument("--port", type=int, default=8050, help="Port for web server (default 8050)")
    args = parser.parse_args()

    save_and_serve(args.db_path, args.output, args.serve, args.port)


if __name__ == "__main__":
    main()

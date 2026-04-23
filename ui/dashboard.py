"""
Dashboard Module for ClimaFlow PoC.

This module provides a fully dynamic, schema-agnostic exploratory OLAP dashboard.
It utilizes absolute pathing for Docker volume compatibility and
Streamlit Session State for data persistence.

Optimized for stable environments with 'streamlit-ace' pre-installed.
"""

import math
import os
from typing import Any, Dict, List, Tuple

import pandas as pd
import streamlit as st
from influxdb_client import InfluxDBClient
from streamlit_ace import st_ace

# Initialize Page Config FIRST - Mandatory for Streamlit
st.set_page_config(page_title="ClimaFlow Explorer", layout="wide")


class CSVMetadataExtractor:
    """
    Responsible for reading the processed CSV files and using Data Introspection
    to extract metadata. Optimized for Dockerized environments.
    """

    @staticmethod
    @st.cache_data
    def get_dynamic_schema(data_dir: str = "/data") -> Dict[str, Any]:
        """
        Scans the absolute data directory for CSV files.

        Args:
            data_dir (str): Absolute path to the mounted volume (default: /data).
            
        Returns:
            Dict: Schema containing discovered zones and metric ranges.
        """
        schema = {"zones": ["FR", "DE-LU", "IT", "ES"], "metrics": {}}

        try:
            weather_path = os.path.join(data_dir, "weather.csv")
            grid_path = os.path.join(data_dir, "grid.csv")

            unique_zones = set()

            def process_dataframe(df: pd.DataFrame, source_category: str):
                """Analyzes a dataframe to update schema metadata."""
                if "zone" in df.columns:
                    unique_zones.update(df["zone"].dropna().unique())

                numeric_cols = df.select_dtypes(include=["number"]).columns
                for col in numeric_cols:
                    if col.lower() not in ["timestamp", "zone", "time", "id", "index"]:
                        min_raw = df[col].min()
                        max_raw = df[col].max()
                        if pd.isna(min_raw) or pd.isna(max_raw):
                            continue

                        min_val, max_val = math.floor(min_raw), math.ceil(max_raw)
                        if min_val == max_val:
                            min_val -= 1.0
                            max_val += 1.0

                        schema["metrics"][col] = {
                            "min": float(min_val),
                            "max": float(max_val),
                            "category": source_category,
                        }

            if os.path.exists(weather_path):
                process_dataframe(pd.read_csv(weather_path), "Meteorological")
            if os.path.exists(grid_path):
                process_dataframe(pd.read_csv(grid_path), "Grid Telemetry")

            if unique_zones:
                schema["zones"] = sorted(list(unique_zones))

        except Exception as e:
            st.sidebar.error(f"Metadata scan failed: {e}")

        return schema


class DatabaseRepository:
    """
    Handles communications with the InfluxDB 2.x API.
    Acts as a bridge between the Flux query language and Pandas.
    """

    def __init__(self):
        """Initializes connection parameters from environment."""
        self.url = os.getenv("INFLUXDB_URL", "http://influxdb:8086")
        self.token = os.getenv("INFLUXDB_TOKEN", "my-super-secret-auth-token")
        self.org = os.getenv("INFLUXDB_ORG", "climaflow_org")
        self.bucket = os.getenv("INFLUXDB_BUCKET", "climaflow")
        self.client = InfluxDBClient(url=self.url, token=self.token, org=self.org)
        self.query_api = self.client.query_api()

    def _execute(self, flux_query: str) -> pd.DataFrame:
        """Executes a Flux script and returns a DataFrame."""
        try:
            df = self.query_api.query_data_frame(flux_query)
            if isinstance(df, list):
                if not df:
                    return pd.DataFrame()
                df = pd.concat(df, ignore_index=True)
            if not df.empty and "_time" in df.columns:
                df["_time"] = pd.to_datetime(df["_time"])
                df.set_index("_time", inplace=True)
                df.sort_index(inplace=True)
            return df
        except Exception as e:
            st.error(f"Influx Error: {e}")
            return pd.DataFrame()

    def execute_dynamic_query(
        self, zones: List[str], metrics_ranges: Dict[str, Tuple[float, float]]
    ) -> pd.DataFrame:
        """
        Constructs and runs an exploratory Flux query based on UI filters.
        """
        filters = (
            " or ".join([f'r["zone"] == "{z}"' for z in zones]) if zones else "true"
        )

        range_logic = []
        for m, (v_min, v_max) in metrics_ranges.items():
            range_logic.append(f'(r["{m}"] >= {v_min} and r["{m}"] <= {v_max})')
        range_str = " and ".join(range_logic) if range_logic else "true"

        query = f"""
        from(bucket: "{self.bucket}")
          |> range(start: 2020-01-01T00:00:00Z)
          |> filter(fn: (r) => r._measurement == "unified_metrics")
          |> filter(fn: (r) => {filters})
          |> pivot(rowKey:["_time"], columnKey: ["_field"], valueColumn: "_value")
          |> filter(fn: (r) => {range_str})
        """
        return self._execute(query)


class DashboardUI:
    """
    Streamlit interface orchestrator.
    Manages the presentation layer, session state, and documentation.
    """

    # Translation map for technical metadata to human-readable labels
    METRIC_DESCRIPTIONS = {
        "temp": "Air Temperature (°C)",
        "wspd": "Wind Speed (m/s)",
        "pres": "Air Pressure (hPa)",
        "rhum": "Relative Humidity (%)",
        "prcp": "Precipitation (mm)",
        "dwpt": "Dew Point (°C)",
        "cldc": "Cloud Cover (%)",
        "net_import": "Net Energy Import (MW)",
        "nuclear": "Nuclear Generation (MW)",
        "solar": "Solar Generation (MW)",
        "wind_onshore": "Wind Onshore (MW)",
        "total_load": "Total Grid Load (MW)"
    }

    def __init__(self):
        """Initializes the repository and fetches the data schema."""
        self.db = DatabaseRepository()
        self.schema = CSVMetadataExtractor.get_dynamic_schema(data_dir="/data")
        
        # Persistent state for analytical results
        if "vis_data" not in st.session_state:
            st.session_state["vis_data"] = None
        if "terminal_data" not in st.session_state:
            st.session_state["terminal_data"] = None

    def render(self):
        """Main rendering loop for the application tabs."""
        st.title("⚡ ClimaFlow: Analytics Dashboard")

        t1, t2, t3 = st.tabs(["🎛️ Visual Explorer", "💻 Flux Terminal", "📚 Documentation"])

        with t1:
            self._render_explorer()
        with t2:
            self._render_terminal()
        with t3:
            self._render_docs()

    def _normalize_series(self, series: pd.Series) -> pd.Series:
        """Scales a numeric series to [0, 1] range for visual alignment."""
        min_val, max_val = series.min(), series.max()
        if max_val == min_val:
            return series * 0.0
        return (series - min_val) / (max_val - min_val)

    def _display_results(self, df: pd.DataFrame, context: str):
        """
        Renders the Visualization Lab with axis selection and normalization.
        Sharing this logic allows for consistent analysis across Explorer and Terminal.
        
        This refactored version explicitly handles non-unique indices by averaging
        duplicates, preventing the 'summing' behavior that distorts normalized scales.
        """
        if df.empty:
            st.warning(f"No results for {context} query.")
            return

        st.markdown(f"### 📊 Dynamic Visualization Lab ({context.title()})")
        numeric_cols = df.select_dtypes(include=['number']).columns.tolist()
        
        # Layout for Visualization Controls
        c1, c2, c3, c4 = st.columns([1, 1, 1, 1])
        with c1: 
            chart_type = st.selectbox("Chart Type", ["Line Chart", "Bar Chart", "Scatter Plot", "Area Chart"], key=f"ct_{context}")
        with c2: 
            x_axis = st.selectbox("X Axis", ["Index (Time)"] + df.columns.tolist(), key=f"xa_{context}")
        with c3: 
            y_axes = st.multiselect("Metrics", numeric_cols, default=numeric_cols[:2] if len(numeric_cols)>=2 else numeric_cols, key=f"ya_{context}")
        with c4: 
            st.markdown("<br>", unsafe_allow_html=True)
            norm = st.checkbox("Normalize Scales", value=True if context=="visual" else False, key=f"norm_{context}")

        # --- REFACTORED NORMALIZATION & AGGREGATION LOGIC ---
        # 1. Create a deep copy for transformation
        plot_df = df.copy()
        
        # 2. Normalize metrics in the flat dataframe before any structural changes
        if norm and y_axes:
            for col in y_axes: 
                plot_df[col] = self._normalize_series(plot_df[col])
            
            # Also normalize the X-axis if it's numeric and we aren't using the Time index
            if x_axis != "Index (Time)" and x_axis in numeric_cols:
                plot_df[x_axis] = self._normalize_series(plot_df[x_axis])

        # 3. Structural Data Preparation
        if chart_type == "Scatter Plot":
            # For scatter plots, we preserve all raw points (no aggregation)
            scatter_data = plot_df.reset_index() if x_axis == "Index (Time)" else plot_df
            x_col = "_time" if x_axis == "Index (Time)" else x_axis
            
            if len(y_axes) >= 1:
                # Plot the first metric against the second, or x against the first
                y_col = y_axes[1] if len(y_axes) > 1 else y_axes[0]
                st.scatter_chart(scatter_data, x=x_col, y=y_col)
        else:
            # For Line, Bar, and Area charts, we must handle the index uniqueness
            if x_axis != "Index (Time)":
                # RESET and GROUP BY to fix the 'summing' bug on axis labels
                # We use .mean() to ensure the [0.0, 1.0] scale is maintained
                plot_df = plot_df.groupby(x_axis)[y_axes].mean()
            else:
                # Use standard Time Index
                plot_df = plot_df[y_axes]

            # Render the requested chart type
            if not plot_df.empty:
                if chart_type == "Line Chart": 
                    st.line_chart(plot_df)
                elif chart_type == "Bar Chart": 
                    st.bar_chart(plot_df)
                elif chart_type == "Area Chart": 
                    st.area_chart(plot_df)
        
        st.divider()
        st.dataframe(df, use_container_width=True)

    def _render_explorer(self):
        """Renders the sidebar-driven exploratory view."""
        if not self.schema["metrics"]:
            st.warning("No metrics detected. Verify that the Spark ETL has finished and data is in /data.")
            return

        with st.sidebar:
            st.header("Exploration Filters")
            z = st.multiselect(
                "Geographical Zones", self.schema["zones"], default=self.schema["zones"]
            )
            ranges = {}
            for m, meta in self.schema["metrics"].items():
                lbl = self.METRIC_DESCRIPTIONS.get(m, m.replace("_", " ").title())
                ranges[m] = st.slider(
                    f"{meta['category']}: {lbl}", 
                    meta["min"], meta["max"], (meta["min"], meta["max"]),
                    key=f"slider_{m}"
                )

            if st.button("Apply Filters", type="primary"):
                st.session_state["vis_data"] = self.db.execute_dynamic_query(z, ranges)

        if st.session_state["vis_data"] is not None:
            self._display_results(st.session_state["vis_data"], context="visual")

    def _render_terminal(self):
        """Renders the raw Flux script terminal using the Ace editor with visualization support."""
        st.markdown("### Manual Flux Terminal")
        st.write("Execute ad-hoc functional queries against the InfluxDB serving layer.")
        
        default_query = f'from(bucket:"climaflow") |> range(start: 2023-01-01T00:00:00Z) |> limit(n:10)'
        
        query = st_ace(
            value=default_query, 
            language="sql", 
            theme="monokai", 
            min_lines=15, 
            key="flux_editor_terminal"
        )
            
        if st.button("Execute Query", type="primary"):
            with st.spinner("Processing on InfluxDB Engine..."):
                st.session_state["terminal_data"] = self.db._execute(query)

        if st.session_state["terminal_data"] is not None:
            self._display_results(st.session_state["terminal_data"], context="terminal")

    def _render_docs(self):
        """Renders a dynamic, introspective documentation suite."""
        st.markdown("## 📖 Project Documentation")
        
        col1, col2 = st.columns(2)
        
        with col1:
            st.markdown("### 🗄️ Active Dataset Schema")
            st.write("ClimaFlow automatically introspects active metrics. Currently discovered:")
            
            weather_fields = [m for m, d in self.schema["metrics"].items() if d["category"] == "Meteorological"]
            grid_fields = [m for m, d in self.schema["metrics"].items() if d["category"] == "Grid Telemetry"]

            if weather_fields:
                st.info("**Meteorological Fields (NOAA/Meteostat)**")
                st.markdown("\n".join([f"- **{f}**: {self.METRIC_DESCRIPTIONS.get(f, 'Observation Data')}" for f in sorted(weather_fields)]))
            
            if grid_fields:
                st.success("**Grid Telemetry Fields (ENTSO-E)**")
                st.markdown("\n".join([f"- **{f}**: {self.METRIC_DESCRIPTIONS.get(f, 'Grid Metric')}" for f in sorted(grid_fields)]))

        with col2:
            st.markdown("### 🔍 Flux Querying Guide")
            st.warning("⚠️ Optimization: Always `pivot` fields to perform math or cross-metric filtering.")
            
            st.markdown("#### Example: Wind vs. Generation")
            st.code("""
from(bucket: "climaflow")
  |> range(start: 2023-01-01T00:00:00Z)
  |> filter(fn: (r) => r._measurement == "unified_metrics")
  |> filter(fn: (r) => r._field == "wspd" or r._field == "wind_onshore")
  |> pivot(rowKey:["_time"], columnKey: ["_field"], valueColumn: "_value")
  |> filter(fn: (r) => r.wspd > 10.0)
            """, language="flux")

        st.divider()
        st.markdown("### 🛠️ Infrastructure Overview")
        st.markdown("""
        - **Ingestion**: Python extraction scripts fetching from ENTSO-E and NOAA APIs.
        - **Processing**: Apache Spark distributed join using a temporal-spatial index.
        - **Serving**: InfluxDB v2 TSDB optimized for exploratory OLAP workloads.
        - **Data Path**: Files are processed in `/data` volume before database ingestion.
        """)


if __name__ == "__main__":
    DashboardUI().render()
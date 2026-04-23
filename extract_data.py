"""
ClimaFlow High-Fidelity Data Extractor

This module automates the extraction of ALL available meteorological metrics
and energy grid telemetry. It follows a schema-agnostic approach to ensure
that no data is lost during the extraction and joining process.
"""

import os
import xml.etree.ElementTree as ET
from datetime import datetime, timedelta
from typing import Any, Dict, List, Optional

import meteostat as ms
import pandas as pd
import requests


class ClimaFlowConfig:
    """
    Centralized configuration for the ClimaFlow extraction pipeline.
    """

    # --- API SECURITY ---
    ENTSOE_API_TOKEN = os.getenv("ENTSOE_TOKEN", "")
    ENTSOE_ENDPOINT = "https://web-api.tp.entsoe.eu/api"

    # --- TEMPORAL SCOPE ---
    START_DATE = pd.Timestamp("2023-01-01", tz="UTC")
    END_DATE = pd.Timestamp("2023-12-31", tz="UTC")

    # --- IO PATHS ---
    DATA_DIR = "data"
    OUTPUT_GRID = os.path.join(DATA_DIR, "grid.csv")
    OUTPUT_WEATHER = os.path.join(DATA_DIR, "weather.csv")


class AssetRegistry:
    """
    Registry for geographical and bidding zone identifiers.
    Maps internal zones to ENTSO-E domains and specific production assets.
    """

    DOMAINS = {
        "FR": "10YFR-RTE------C",
        "DE-LU": "10Y1001A1001A82H",
        "IT": "10YIT-GRTN-----B",
        "ES": "10YES-REE------0",
    }

    INTENSIVE_ASSETS = {
        "IT": [
            {"name": "Sicily Solar", "lat": 37.50, "lon": 15.00, "type": "solar"},
            {"name": "Sardinia Wind", "lat": 40.12, "lon": 8.70, "type": "wind"},
        ],
        "DE-LU": [
            {"name": "North Sea Wind", "lat": 54.17, "lon": 7.68, "type": "wind"},
            {"name": "Neurath Lignite", "lat": 51.03, "lon": 6.61, "type": "fossil"},
        ],
        "FR": [
            {
                "name": "Gravelines Nuclear",
                "lat": 51.01,
                "lon": 2.13,
                "type": "nuclear",
            },
            {"name": "Cestas Solar", "lat": 44.70, "lon": -0.76, "type": "solar"},
        ],
        "ES": [
            {"name": "Almaraz Nuclear", "lat": 39.80, "lon": -5.69, "type": "nuclear"},
            {"name": "Galicia Wind", "lat": 43.36, "lon": -8.41, "type": "wind"},
        ],
    }


class WeatherAssetExtractor:
    """
    Responsible for fetching and aggregating meteorological metrics for asset locations.
    """

    @staticmethod
    def extract() -> None:
        """
        Fetches all hourly weather columns. Implements greedy station discovery
        and averages every numeric metric across a zone's assets.

        Handles NAType errors by checking for null values before rounding.
        """
        print("[INFO] Initiating High-Fidelity Weather Extraction...")
        all_records = []
        start_naive = ClimaFlowConfig.START_DATE.replace(tzinfo=None).to_pydatetime()
        end_naive = ClimaFlowConfig.END_DATE.replace(tzinfo=None).to_pydatetime()

        for zone, assets in AssetRegistry.INTENSIVE_ASSETS.items():
            zone_dfs = []
            for asset in assets:
                try:
                    point = ms.Point(asset["lat"], asset["lon"])
                    # Use the functional API for station discovery
                    stations_df = ms.stations.nearby(point, limit=5)

                    if stations_df.empty:
                        continue

                    # Fallback through nearby stations if data is missing
                    for station_id in stations_df.index:
                        query = ms.hourly(station_id, start_naive, end_naive)
                        data = query.fetch()

                        if data is not None and not data.empty:
                            # Filter for numeric columns to ensure mathematical operations succeed
                            numeric_df = data.select_dtypes(include=["number"]).copy()
                            # Tag columns with asset name to keep them distinct during join
                            numeric_df.columns = [
                                f"{asset['name']}_{c}" for c in numeric_df.columns
                            ]
                            zone_dfs.append(numeric_df)
                            break

                except Exception as e:
                    print(f"  [ERR] Weather failed for {asset['name']}: {e}")

            if zone_dfs:
                # Merge asset-specific data and fill temporal gaps
                combined = pd.concat(zone_dfs, axis=1).ffill().bfill()

                # Identify unique base metrics (temp, wspd, rhum, etc.)
                all_cols = combined.columns
                base_metrics = set([c.split("_", 2)[-1] for c in all_cols])

                zone_profile = pd.DataFrame(index=combined.index)
                for metric in base_metrics:
                    # Spatially average the same metric across all assets in the zone
                    related_cols = [c for c in all_cols if c.endswith(f"_{metric}")]
                    zone_profile[metric] = combined[related_cols].mean(axis=1)

                for ts, row in zone_profile.iterrows():
                    record = {
                        "timestamp": ts.strftime("%Y-%m-%dT%H:%M:%SZ"),
                        "zone": zone,
                    }
                    for metric in base_metrics:
                        val = row[metric]
                        # FIX: Handle NAType. Standard round() fails on Pandas Null types.
                        if pd.notnull(val):
                            record[metric] = round(float(val), 3)
                        else:
                            record[metric] = 0.0  # Default to 0.0 if entirely missing
                    all_records.append(record)

        if all_records:
            pd.DataFrame(all_records).to_csv(
                ClimaFlowConfig.OUTPUT_WEATHER, index=False
            )
            print(
                f"[SUCCESS] High-fidelity weather saved to {ClimaFlowConfig.OUTPUT_WEATHER}"
            )


class EntsoeAPIExtractor:
    """
    Handles communication with the ENTSO-E REST API.
    """

    def __init__(self):
        self.token = ClimaFlowConfig.ENTSOE_API_TOKEN
        self.endpoint = ClimaFlowConfig.ENTSOE_ENDPOINT

    def _get_params(self, doc_type: str, domain: str) -> Dict[str, str]:
        """
        Builds the REST API parameter set.
        Maps Domain based on document type (in_Domain vs outBiddingZone_Domain).
        """
        params = {
            "securityToken": self.token,
            "documentType": doc_type,
            "processType": "A16",
            "periodStart": ClimaFlowConfig.START_DATE.strftime("%Y%m%d%H%M"),
            "periodEnd": ClimaFlowConfig.END_DATE.strftime("%Y%m%d%H%M"),
        }
        if doc_type == "A75":
            params["in_Domain"] = domain
        else:
            params["outBiddingZone_Domain"] = domain
        return params

    def _parse_xml_points(self, root: ET.Element) -> pd.DataFrame:
        """
        Parses TimeSeries XML results into a DataFrame.
        Captures all available PSR types (Production System Resources).
        """
        records = []
        ns = {"ns": root.tag.split("}")[0].strip("{")} if "}" in root.tag else {}

        reason = root.find(".//{*}Reason", ns)
        if reason is not None:
            return pd.DataFrame(columns=["timestamp", "type", "qty"])

        for ts in root.findall(".//{*}TimeSeries"):
            psr_node = ts.find(".//{*}MktPSRType/ns:psrType", ns)
            type_code = psr_node.text if psr_node is not None else "TOTAL_LOAD"

            for period in ts.findall(".//{*}Period"):
                start_str = period.find(".//{*}start", ns).text
                res_mins = (
                    60 if "60" in period.find(".//{*}resolution", ns).text else 15
                )
                start_dt = pd.to_datetime(start_str)

                for point in period.findall(".//{*}Point"):
                    pos = int(point.find("ns:position", ns).text)
                    qty = float(point.find("ns:quantity", ns).text)
                    timestamp = start_dt + timedelta(minutes=(pos - 1) * res_mins)
                    records.append(
                        {"timestamp": timestamp, "type": type_code, "qty": qty}
                    )

        return pd.DataFrame(records)

    def extract_all(self) -> None:
        """
        Iterates through configured domains and pulls ALL grid metrics.
        Calculates Net Import dynamically based on the full generation set.
        """
        if not self.token:
            print("[WARN] ENTSOE_TOKEN missing. Skipping grid extraction.")
            return

        print("[INFO] Fetching all available grid telemetry (A75 & A65)...")
        all_grid_data = []

        for zone, eic in AssetRegistry.DOMAINS.items():
            try:
                res_gen = requests.get(
                    self.endpoint, params=self._get_params("A75", eic)
                )
                gen_df = self._parse_xml_points(ET.fromstring(res_gen.content))

                res_load = requests.get(
                    self.endpoint, params=self._get_params("A65", eic)
                )
                load_df = self._parse_xml_points(ET.fromstring(res_load.content))

                if gen_df.empty or load_df.empty:
                    continue

                # Transform long-format generation to wide-format columns
                gen_pivot = gen_df.pivot_table(
                    index="timestamp", columns="type", values="qty", aggfunc="sum"
                ).fillna(0)
                load_pivot = (
                    load_df.groupby("timestamp")["qty"].sum().rename("total_load")
                )

                # Synchronize to hourly resolution
                combined = (
                    pd.concat([gen_pivot, load_pivot], axis=1)
                    .resample("h")
                    .mean()
                    .dropna()
                )

                # Map technical codes to human-readable field names
                psr_map = {
                    "B01": "biomass",
                    "B02": "fossil_brown_coal/lignite",
                    "B03": "fossil_coal-derived_gas",
                    "B04": "fossil_gas",
                    "B05": "fossil_hard_coal",
                    "B06": "fossil_oil",
                    "B07": "fossil_oil_shale",
                    "B08": "fossil_peat",
                    "B09": "geothermal",
                    "B10": "hydro_pumped_storage",
                    "B11": "hydro_run-of-river_and_poundage",
                    "B12": "hydro_water_reservoir",
                    "B13": "marine",
                    "B14": "nuclear",
                    "B15": "other_renewable",
                    "B16": "solar",
                    "B17": "waste",
                    "B18": "wind_offshore",
                    "B19": "wind_onshore",
                    "B20": "other",
                }
                combined.columns = [psr_map.get(c, c) for c in combined.columns]

                for ts, row in combined.iterrows():
                    # Net Import = Load - Sum(All Generation Types)
                    gen_cols = [c for c in combined.columns if c != "total_load"]
                    total_gen = row[gen_cols].sum()
                    net_imp = row["total_load"] - total_gen

                    record = {
                        "timestamp": ts.strftime("%Y-%m-%dT%H:%M:%SZ"),
                        "zone": zone,
                        "net_import": round(net_imp, 2),
                    }
                    # Dynamically add all preserved columns to the CSV output
                    for col in combined.columns:
                        record[col] = round(row[col], 2)
                    all_grid_data.append(record)

                print(f"  [OK] Full grid telemetry extracted for {zone}")
            except Exception as e:
                print(f"  [ERR] Grid API failed for {zone}: {e}")

        if all_grid_data:
            pd.DataFrame(all_grid_data).to_csv(ClimaFlowConfig.OUTPUT_GRID, index=False)


class ClimaFlowETL:
    """
    Main orchestrator for the data extraction phase.
    """

    @staticmethod
    def run() -> None:
        """
        Executes both weather and grid telemetry extraction.
        """
        if not os.path.exists(ClimaFlowConfig.DATA_DIR):
            os.makedirs(ClimaFlowConfig.DATA_DIR)

        WeatherAssetExtractor.extract()
        EntsoeAPIExtractor().extract_all()
        print("[INFO] High-Fidelity Extraction Phase Complete.")


if __name__ == "__main__":
    ClimaFlowETL.run()

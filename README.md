# **⚡ ClimaFlow**

**Bridging Climatology and Energy Grid Resilience at Scale.**

ClimaFlow is a distributed Big Data framework designed to unify disparate data silos from global meteorological sources and European electrical grid telemetry. By correlating high-fidelity weather patterns with real-time grid stress, ClimaFlow empowers stakeholders to identify "Thermal Ceilings," "Dunkelflaute" risks, and renewable displacement ratios through an intuitive discovery engine.

## **🏗️ The Architecture**

ClimaFlow utilizes a modern **Medallion-inspired Architecture** to handle high-velocity time-series data:

1. **Ingestion (Python/APIs):** Multi-threaded extractors fetching from **NOAA (Meteostat)** and **ENTSO-E**.  
2. **Processing (Apache Spark):** A distributed temporal-spatial join engine that aligns point-data (stations) with polygon-data (bidding zones).  
3. **Serving (InfluxDB v2):** A specialized TSDB providing math-on-read capabilities via the **Flux** functional language.  
4. **Presentation (Streamlit):** A schema-agnostic dashboard featuring a **Visualization Lab** and a **Raw Flux Terminal**.

## **🚦 Getting Started**

### **1\. Prerequisites**

Ensure your host machine has the following installed:

* **Docker & Docker Compose** (Container orchestration)  
* **Java 17 & SBT** (For compiling the Spark Scala JAR)  
* **Python 3.11+** (For local ETL scripts)

### **2\. The ENTSO-E Onboarding**

To fetch real-time grid data, you must register for an API token from the ENTSO-E Transparency Platform.

1. **Register:** Create an account at the [ENTSO-E Transparency Portal](https://transparency.entsoe.eu/).  
2. **Request Access:** Access to the Restful API is not granted by default. You must send an email to **transparency@entsoe.eu** with the subject Restful API Access.  
3. **Use Case:** In the body, specify the email address linked to your account.  
4. **Generate Token:** Once confirmed, go to your Profile Settings and generate your **API Token**.  
5. **Configure Environment:** Add your token to your shell environment or a .env file:  
   export ENTSOE\_TOKEN="your-hexadecimal-token-here"

## **🛠️ Installation & Deployment**

### **A. Compile the Spark ETL**

Before starting the containers, the Scala source must be compiled into a "Fat JAR" for the Spark cluster.

\# From the project root  
sbt assembly

### **B. Launch Infrastructure**

Bring up the InfluxDB, Spark, and Streamlit stack:

docker-compose up \--build

### **C. Execute Ingestion**

Run the extraction scripts to populate the /data volume.

\# Extract Grid and Weather data from 01/01/2023 to 07/01/2023  
python extract\_data.py \--start 2023-01-01 \--end 2023-01-07

The Spark job will automatically detect new files in /data, perform the join, and push unified records to **InfluxDB**.

## **📊 Analytical Showcases**

Once the system is live at localhost:8501, you can run personalized queries.

| Scenario | Objective | Metric Correlation |
| :---- | :---- | :---- |
| **Thermal Sensitivity** | Identify demand spikes | temp vs total\_load |
| **Cloud Penalty** | Quantify solar degradation | cldc vs solar |
| **Renewable Displacement** | Effective gas substitution | wind\_onshore vs fossil\_gas |

### **The Power User Terminal**

For complex math (e.g., calculating Wind Efficiency based on Barometric Pressure), use the **Flux Terminal** tab:

from(bucket: "climaflow")  
  |\> range(start: 2023-01-01T00:00:00Z)  
  |\> filter(fn: (r) \=\> r.\_measurement \== "unified\_metrics")  
  |\> pivot(rowKey:\["\_time"\], columnKey: \["\_field"\], valueColumn: "\_value")  
  |\> map(fn: (r) \=\> ({ r with yield\_index: r.wind\_onshore / r.wspd }))

## **🛡️ Security & Privacy**

* **Vulnerability Exposure:** ClimaFlow unifies public data. Users are cautioned that identifying specific "Grid Stress Signatures" can expose national infrastructure vulnerabilities.  
* **Ethics:** This tool is intended for infrastructure optimization. Misuse for market manipulation or price gouging during supply crises is strictly discouraged.

## **📝 License**

Distributed under the MIT License. See LICENSE for more information.

**Author:** Alessandro Monticelli

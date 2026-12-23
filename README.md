<div align="center">
  <img src="https://capsule-render.vercel.app/api?type=soft&color=0:090a0f,55:111827,100:1e293b&height=175&section=header&text=OncoTrend%20Pro&fontSize=38&fontColor=f8fafc&fontAlignY=42&desc=PySpark%20and%20HDFS%20Clinical%20Statistical%20Footprinting%20Platform&descColor=94a3b8&descAlignY=66&descSize=15&animation=fadeIn" width="100%" alt="OncoTrend-Pro Banner" />

  <br />

  <!-- Tech Stack Badges -->
  <p>
    <img src="https://img.shields.io/badge/Python-3.10%2B-1E293B?logo=python&style=flat-square&labelColor=090A0F&logoColor=E2E8F0" alt="Python" />
    <img src="https://img.shields.io/badge/Apache%20Spark-PySpark%204.0-1E293B?logo=apachespark&style=flat-square&labelColor=090A0F&logoColor=E2E8F0" alt="PySpark" />
    <img src="https://img.shields.io/badge/Hadoop-HDFS%20Data%20Tiering-1E293B?logo=apachehadoop&style=flat-square&labelColor=090A0F&logoColor=E2E8F0" alt="Hadoop HDFS" />
    <img src="https://img.shields.io/badge/Flask-3.1.3-1E293B?logo=flask&style=flat-square&labelColor=090A0F&logoColor=E2E8F0" alt="Flask" />
    <img src="https://img.shields.io/badge/Pandas-2.3.3-1E293B?logo=pandas&style=flat-square&labelColor=090A0F&logoColor=E2E8F0" alt="Pandas" />
    <img src="https://img.shields.io/badge/Chart.js-Radar%20Profiling-1E293B?logo=chartdotjs&style=flat-square&labelColor=090A0F&logoColor=E2E8F0" alt="Chart.js" />
  </p>

  <!-- GitHub Dynamic Badges -->
  <p>
    <img src="https://img.shields.io/github/stars/j-pushkaraj/OncoTrend-Pro?logo=github&style=flat-square&labelColor=090A0F&logoColor=E2E8F0&color=1E293B" alt="GitHub Stars" />
    <img src="https://img.shields.io/github/forks/j-pushkaraj/OncoTrend-Pro?logo=github&style=flat-square&labelColor=090A0F&logoColor=E2E8F0&color=1E293B" alt="GitHub Forks" />
    <img src="https://img.shields.io/github/repo-size/j-pushkaraj/OncoTrend-Pro?style=flat-square&labelColor=090A0F&color=1E293B" alt="Repo Size" />
    <img src="https://img.shields.io/github/last-commit/j-pushkaraj/OncoTrend-Pro?style=flat-square&labelColor=090A0F&color=1E293B" alt="Last Commit" />
  </p>

  <!-- Quick Anchor Nav Bar -->
  <p>
    <a href="#overview"><strong>Overview</strong></a> •
    <a href="#features"><strong>Features</strong></a> •
    <a href="#architecture"><strong>Architecture</strong></a> •
    <a href="#tech-stack"><strong>Tech Stack</strong></a> •
    <a href="#getting-started"><strong>Getting Started</strong></a> •
    <a href="#structure"><strong>Structure</strong></a> •
    <a href="#clinical-domains"><strong>Domains & API</strong></a>
  </p>
</div>

<div align="center">
  <img src="https://raw.githubusercontent.com/j-pushkaraj/j-pushkaraj/main/assets/divider.svg" width="100%" alt="" />
</div>

<a id="overview"></a>
## Overview

**OncoTrend Pro** is a Hadoop/Spark-backed **clinical statistical footprinting and diagnostic visualization platform**. Instead of an opaque black-box label, it compares patient biomarker measurements against population baselines computed across **4 UCI clinical datasets** stored in an HDFS-structured data lake, rendering multi-dimensional **Radar Charts** and transparent per-biomarker **Z-Score (`σ-dev`) interpretations**.

> [!CAUTION]
> **Educational & Demonstration Disclaimer:** All reference baselines are derived from public UCI Machine Learning Repository clinical datasets for academic Big Data analytics demonstration only. **This application is not a medical device and must not be used for clinical diagnosis.**

<div align="center">
  <img src="https://raw.githubusercontent.com/j-pushkaraj/j-pushkaraj/main/assets/divider.svg" width="100%" alt="" />
</div>

<a id="features"></a>
## Key Features

| Pillar | Capability | Technical Details |
| :--- | :--- | :--- |
| 🐘 **HDFS-Layered Data Architecture** | Structured Raw → Processed Pipeline | Organizes source CSV cohorts under `hdfs/user/hadoop/raw/` and publishes aggregated population baselines to `hdfs/user/hadoop/processed/clinical_baselines.json`. |
| ⚡ **PySpark Distributed Aggregation** | Resilient Spark + Fallback Engine | Computes class-wise `mean`, `stddev`, `min`, and `max` per biomarker using `PySpark` (`local[*]`), with automatic Pandas distributed-emulation fallback if JVM constraints arise. |
| 🧬 **4 Clinical Diagnostic Domains** | Dynamic Multi-Disease Profiling | Supports **Breast Cancer**, **Cervical Cancer**, **Lung Cancer**, and **Chronic Kidney Disease** with auto-generated domain inputs, clinical units, and reference ranges via `/get_meta`. |
| 📐 **Z-Score (`σ-dev`) Footprinting** | Scale-Invariant Biomarker Scoring | Evaluates each feature using `|value - mean| / std` across class baselines, classifying deviations into **Typical (`0.0–1.0`)**, **Deviating (`1.0–2.5`)**, and **Critical (`2.5+`)**. |
| 🕸️ **Interactive Chart.js Radar View** | Visual Similarity Overlay | Plots patient measurements directly over dashed historical class baselines (e.g., `Malignant` vs. `Benign`) so physiological alignment is immediately readable. |
| 💎 **Glassmorphic Dark Clinical UI** | Instant Interpretability | Color-coded diagnostic status strips (`#ff4d4d` high risk / `#4dff88` low risk) paired with human-readable biomarker alignment cards. |

<div align="center">
  <img src="https://raw.githubusercontent.com/j-pushkaraj/j-pushkaraj/main/assets/divider.svg" width="100%" alt="" />
</div>

<a id="architecture"></a>
## System Architecture

```mermaid
flowchart LR
    subgraph RawLayer["HDFS Raw Layer (hdfs/user/hadoop/raw/)"]
        BC["breast_cancer.csv"]
        CC["cervical_cancer.csv"]
        LC["lung_cancer.csv"]
        CKD["chronic_kidney_disease.csv"]
    end

    subgraph Engine["Batch Analytics Engine (analytics.py)"]
        Clean["Pandas Numeric Coercion\n& Mean Imputation"]
        Spark["PySpark GroupBy Aggregation\n(mean, std, min, max)"]
        Fallback["Pandas Emulation Fallback"]
    end

    subgraph Registry["HDFS Processed Layer"]
        JSON[("clinical_baselines.json")]
    end

    subgraph WebApp["Flask API & Dashboard (app.py :5001)"]
        Meta["GET /get_meta?domain=..."]
        Analyze["POST /analyze\n(Z-Score & Majority Alignment)"]
        UI["Chart.js Radar & Z-Score Cards\n(templates/index.html)"]
    end

    BC & CC & LC & CKD --> Clean
    Clean --> Spark
    Spark -.->|On JVM Fallback| Fallback
    Spark --> JSON
    Fallback --> JSON
    JSON --> Meta
    JSON --> Analyze
    Meta -->|Dynamic Units and Ranges| UI
    UI -->|Patient Biomarkers| Analyze
    Analyze -->|Diagnosis, Radar and σ-dev| UI

    style RawLayer fill:#0f172a,stroke:#64748b,stroke-width:1.5px,color:#f8fafc
    style Engine fill:#111827,stroke:#818cf8,stroke-width:1.5px,color:#f8fafc
    style Registry fill:#1e293b,stroke:#94a3b8,stroke-width:1.5px,color:#f8fafc
    style WebApp fill:#0b1120,stroke:#38bdf8,stroke-width:1.5px,color:#f8fafc
    style Spark fill:#171c2b,stroke:#a5b4fc,stroke-width:1.5px,color:#f8fafc
    style JSON fill:#0f172a,stroke:#64748b,stroke-width:1.5px,color:#f8fafc
```

<div align="center">
  <img src="https://raw.githubusercontent.com/j-pushkaraj/j-pushkaraj/main/assets/divider.svg" width="100%" alt="" />
</div>

<a id="tech-stack"></a>
## Tech Stack

| Layer | Technology | Purpose |
| :--- | :--- | :--- |
| **Big Data Processing** | ![PySpark](https://img.shields.io/badge/PySpark-4.0.2-1E293B?logo=apachespark&style=flat-square&labelColor=090A0F&logoColor=E2E8F0) ![Hadoop](https://img.shields.io/badge/HDFS-Directory%20Tiering-1E293B?logo=apachehadoop&style=flat-square&labelColor=090A0F&logoColor=E2E8F0) | Distributed cohort grouping (`mean`, `stddev`, `min`, `max`) & raw/processed storage layout |
| **Data Engineering** | ![Pandas](https://img.shields.io/badge/Pandas-2.3.3-1E293B?logo=pandas&style=flat-square&labelColor=090A0F&logoColor=E2E8F0) ![OpenPyXL](https://img.shields.io/badge/OpenPyXL-3.1.5-1E293B?style=flat-square&labelColor=090A0F) ![UCI](https://img.shields.io/badge/ucimlrepo-UCI%20Datasets-1E293B?style=flat-square&labelColor=090A0F) | CSV ingestion, NaN imputation, label normalization & fallback aggregation |
| **Web API & Server** | ![Flask](https://img.shields.io/badge/Flask-3.1.3-1E293B?logo=flask&style=flat-square&labelColor=090A0F&logoColor=E2E8F0) ![Python](https://img.shields.io/badge/Python-JSON%20Registry-1E293B?logo=python&style=flat-square&labelColor=090A0F&logoColor=E2E8F0) | Dynamic domain metadata serving & real-time Z-score diagnostic profiling on port `5001` |
| **Visualization & UI** | ![Chart.js](https://img.shields.io/badge/Chart.js-Radar%20Chart-1E293B?logo=chartdotjs&style=flat-square&labelColor=090A0F&logoColor=E2E8F0) ![CSS3](https://img.shields.io/badge/CSS3-Glassmorphism-1E293B?logo=css3&style=flat-square&labelColor=090A0F&logoColor=E2E8F0) ![Font Awesome](https://img.shields.io/badge/Font%20Awesome-6.4-1E293B?logo=fontawesome&style=flat-square&labelColor=090A0F&logoColor=E2E8F0) | Multi-axis radar overlays, dynamic clinical forms & σ-dev interpretation cards |

<div align="center">
  <img src="https://raw.githubusercontent.com/j-pushkaraj/j-pushkaraj/main/assets/divider.svg" width="100%" alt="" />
</div>

<a id="getting-started"></a>
## Getting Started

### Prerequisites
- **Python 3.10+**
- **Java (JDK 11/17+)** *(optional — required for native PySpark execution; if unavailable, `analytics.py` seamlessly runs in Pandas distributed-emulation mode)*

### 1. Clone the Repository
```bash
git clone https://github.com/j-pushkaraj/OncoTrend-Pro.git
cd OncoTrend-Pro
```

### 2. Install Dependencies
```bash
python3 -m venv venv
source venv/bin/activate      # macOS / Linux
# venv\Scripts\activate       # Windows

pip install -r requirements.txt
```

### 3. Synchronize HDFS Clinical Baselines
Run the analytics pipeline to process the raw UCI datasets and regenerate `hdfs/user/hadoop/processed/clinical_baselines.json`:
```bash
python analytics.py
```

### 4. Launch the Web Dashboard
```bash
python app.py
```
Access OncoTrend Pro at **`http://127.0.0.1:5001`**.

<div align="center">
  <img src="https://raw.githubusercontent.com/j-pushkaraj/j-pushkaraj/main/assets/divider.svg" width="100%" alt="" />
</div>

<a id="structure"></a>
## Project Structure

```text
OncoTrend-Pro/
├── analytics.py                                # PySpark + Pandas fallback baseline aggregation pipeline
├── app.py                                      # Flask server (port 5001), Z-score profiler & JSON APIs
├── requirements.txt                            # Python dependency manifest
├── trends.json                                 # Compact legacy Breast Cancer reference averages
├── hdfs/
│   └── user/
│       └── hadoop/
│           ├── raw/                            # Source UCI clinical CSV cohorts
│           │   ├── breast_cancer.csv
│           │   ├── cervical_cancer.csv
│           │   ├── chronic_kidney_disease.csv
│           │   └── lung_cancer.csv
│           └── processed/
│               └── clinical_baselines.json     # Unified statistical baseline registry (mean, std, min, max)
├── static/
│   └── style.css                               # Dark glassmorphic styling & responsive layout
└── templates/
    └── index.html                              # Dynamic form generator, Chart.js radar & σ-dev cards
```

<div align="center">
  <img src="https://raw.githubusercontent.com/j-pushkaraj/j-pushkaraj/main/assets/divider.svg" width="100%" alt="" />
</div>

<a id="clinical-domains"></a>
## Clinical Domains, Z-Score Scale & Endpoints

<details>
<summary><strong>Click to expand Supported Domains, Z-Score Guide & Flask Routes</strong></summary>

### Supported Clinical Domains (`analytics.py`)

| Domain | Raw Dataset | Tracked Biomarkers | Target Classes |
| :--- | :--- | :--- | :--- |
| **Breast Cancer** | `breast_cancer.csv` | Radius Mean (`mm`), Texture Mean (`gray`), Perim. Mean (`mm`), Area Mean (`mm²`), Smooth. Mean (`ratio`) | `Malignant`, `Benign` |
| **Cervical Cancer** | `cervical_cancer.csv` | Patient Age (`yrs`), Partners (`count`), Pregnancies (`count`), Smoking Yrs (`yrs`) | `High Risk`, `Low Risk` |
| **Lung Cancer** | `lung_cancer.csv` | Lung Var A–E (`idx`) | `Type 1`, `Type 2`, `Type 3` |
| **Chronic Kidney Disease** | `chronic_kidney_disease.csv` | Patient Age (`yrs`), Blood Pressure (`mmHg`), Blood Glucose (`mgs/dl`), Blood Urea (`mgs/dl`), Serum Creatinine (`mgs/dl`) | `Positive`, `Negative` |

### Z-Score (`σ-dev`) Interpretation Scale

| Z-Score (`σ-dev`) | Tier | Clinical Interpretation |
| :--- | :--- | :--- |
| **`0.0 – 1.0`** | 🟢 Typical | Within typical range of the closest baseline distribution |
| **`1.0 – 2.5`** | 🟡 Deviating | Outside normal variance; moderate statistical drift |
| **`2.5+`** | 🔴 Critical | Highly atypical for norm; strong statistical outlier |

### Flask API Routes (`app.py`)

| Route | Method | Description |
| :--- | :--- | :--- |
| `/` | `GET` | Renders dashboard populated with all domains present in `clinical_baselines.json` |
| `/get_meta?domain=<name>` | `GET` | Returns feature tuples, units, min/max reference ranges, and class labels |
| `/analyze` | `POST` | Accepts `{ domain, inputs }`; returns `diagnosis`, `color`, per-feature `interpretations`, and `radar` datasets |

</details>

<div align="center">
  <img src="https://raw.githubusercontent.com/j-pushkaraj/j-pushkaraj/main/assets/divider.svg" width="100%" alt="" />
</div>

## Author & Credits

<div align="center">
  <strong>Pushkaraj Joshi</strong><br />
  <sub>Developed with Sanket Urade & Satyam Mishra • Guided by Prof. Pooja Korde (G.H. Raisoni College of Engineering and Management, Pune)</sub><br /><br />
  <a href="https://github.com/j-pushkaraj">
    <img src="https://img.shields.io/badge/GitHub-j--pushkaraj-1E293B?logo=github&style=flat-square&labelColor=090A0F&logoColor=E2E8F0" alt="Pushkaraj Joshi GitHub" />
  </a>

  <br /><br />
  <img src="https://raw.githubusercontent.com/j-pushkaraj/j-pushkaraj/main/assets/footer.svg" width="100%" alt="OncoTrend-Pro Footer" />
</div>

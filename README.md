<div align="center">
  <img src="https://capsule-render.vercel.app/api?type=waving&color=0:881337,50:e11d48,100:f97316&height=210&section=header&text=OncoTrend%20Pro&fontSize=44&fontColor=ffffff&fontAlignY=38&desc=PySpark%20and%20HDFS%20Clinical%20Statistical%20Footprinting%20Platform&descAlignY=60&descSize=17&animation=fadeIn" width="100%" alt="OncoTrend-Pro Banner" />
  <p>
    <img src="https://readme-typing-svg.demolab.com?font=JetBrains+Mono&weight=600&size=16&duration=3000&pause=1000&color=FB7185&center=true&vCenter=true&width=760&height=34&lines=HDFS-Layered+PySpark+Clinical+Risk+Analytics+Pipeline;Multi-Cancer+Biomarker+Z-Score+Footprinting+Engine;Interactive+Chart.js+Diagnostic+Radar+Visualizations" alt="Animated Highlights" />
  </p>


  <br />

  <!-- Tech Stack Badges -->
  <p>
    <img src="https://img.shields.io/badge/Python-3.10%2B-3776AB?style=for-the-badge&logo=python&logoColor=white" alt="Python" />
    <img src="https://img.shields.io/badge/Apache%20Spark-PySpark%204.0-E25A1C?style=for-the-badge&logo=apachespark&logoColor=white" alt="PySpark" />
    <img src="https://img.shields.io/badge/Hadoop-HDFS%20Data%20Tiering-F97316?style=for-the-badge&logo=apachehadoop&logoColor=white" alt="Hadoop HDFS" />
    <img src="https://img.shields.io/badge/Flask-3.1.3-881337?style=for-the-badge&logo=flask&logoColor=white" alt="Flask" />
    <img src="https://img.shields.io/badge/Pandas-2.3.3-150458?style=for-the-badge&logo=pandas&logoColor=white" alt="Pandas" />
    <img src="https://img.shields.io/badge/Chart.js-Radar%20Profiling-E11D48?style=for-the-badge&logo=chartdotjs&logoColor=white" alt="Chart.js" />
  </p>

  <!-- GitHub Dynamic Badges -->
  <p>
    <img src="https://img.shields.io/github/stars/j-pushkaraj/OncoTrend-Pro?style=for-the-badge&color=881337&logo=github" alt="GitHub Stars" />
    <img src="https://img.shields.io/github/forks/j-pushkaraj/OncoTrend-Pro?style=for-the-badge&color=e11d48&logo=github" alt="GitHub Forks" />
    <img src="https://img.shields.io/github/repo-size/j-pushkaraj/OncoTrend-Pro?style=for-the-badge&color=ea580c" alt="Repo Size" />
    <img src="https://img.shields.io/github/last-commit/j-pushkaraj/OncoTrend-Pro?style=for-the-badge&color=f97316" alt="Last Commit" />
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
  <img src="https://raw.githubusercontent.com/j-pushkaraj/j-pushkaraj/main/assets/divider.svg?v=3" width="100%" alt="" />
</div>

<a id="overview"></a>
## 🌟 Overview

**OncoTrend Pro** is a Hadoop/Spark-backed **clinical statistical footprinting and diagnostic visualization platform**. Instead of an opaque black-box label, it compares patient biomarker measurements against population baselines computed across **4 UCI clinical datasets** stored in an HDFS-structured data lake, rendering multi-dimensional **Radar Charts** and transparent per-biomarker **Z-Score (`σ-dev`) interpretations**.

> [!CAUTION]
> **Educational & Demonstration Disclaimer:** All reference baselines are derived from public UCI Machine Learning Repository clinical datasets for academic Big Data analytics demonstration only. **This application is not a medical device and must not be used for clinical diagnosis.**

<div align="center">
  <img src="https://raw.githubusercontent.com/j-pushkaraj/j-pushkaraj/main/assets/divider.svg?v=3" width="100%" alt="" />
</div>

<a id="features"></a>
## ✨ Key Features

| Pillar | Capability | Technical Details |
| :--- | :--- | :--- |
| 🐘 **HDFS-Layered Data Architecture** | Structured Raw → Processed Pipeline | Organizes source CSV cohorts under `hdfs/user/hadoop/raw/` and publishes aggregated population baselines to `hdfs/user/hadoop/processed/clinical_baselines.json`. |
| ⚡ **PySpark Distributed Aggregation** | Resilient Spark + Fallback Engine | Computes class-wise `mean`, `stddev`, `min`, and `max` per biomarker using `PySpark` (`local[*]`), with automatic Pandas distributed-emulation fallback if JVM constraints arise. |
| 🧬 **4 Clinical Diagnostic Domains** | Dynamic Multi-Disease Profiling | Supports **Breast Cancer**, **Cervical Cancer**, **Lung Cancer**, and **Chronic Kidney Disease** with auto-generated domain inputs, clinical units, and reference ranges via `/get_meta`. |
| 📐 **Z-Score (`σ-dev`) Footprinting** | Scale-Invariant Biomarker Scoring | Evaluates each feature using `|value - mean| / std` across class baselines, classifying deviations into **Typical (`0.0–1.0`)**, **Deviating (`1.0–2.5`)**, and **Critical (`2.5+`)**. |
| 🕸️ **Interactive Chart.js Radar View** | Visual Similarity Overlay | Plots patient measurements directly over dashed historical class baselines (e.g., `Malignant` vs. `Benign`) so physiological alignment is immediately readable. |
| 💎 **Glassmorphic Dark Clinical UI** | Instant Interpretability | Color-coded diagnostic status strips (`#ff4d4d` high risk / `#4dff88` low risk) paired with human-readable biomarker alignment cards. |

<div align="center">
  <img src="https://raw.githubusercontent.com/j-pushkaraj/j-pushkaraj/main/assets/divider.svg?v=3" width="100%" alt="" />
</div>

<a id="architecture"></a>
## 🏗️ System Architecture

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

    style RawLayer fill:#fff1f2,stroke:#881337,stroke-width:2px,color:#4c0519
    style Engine fill:#fff7ed,stroke:#f97316,stroke-width:2px,color:#7c2d12
    style Registry fill:#fef2f2,stroke:#e11d48,stroke-width:2px,color:#881337
    style WebApp fill:#f8fafc,stroke:#334155,stroke-width:2px,color:#0f172a
    style Spark fill:#ffedd5,stroke:#ea580c,stroke-width:2px,color:#7c2d12
    style JSON fill:#ffe4e6,stroke:#e11d48,stroke-width:2px,color:#881337
```

<div align="center">
  <img src="https://raw.githubusercontent.com/j-pushkaraj/j-pushkaraj/main/assets/divider.svg?v=3" width="100%" alt="" />
</div>

<a id="tech-stack"></a>
## 🛠️ Tech Stack

| Layer | Technology | Purpose |
| :--- | :--- | :--- |
| **Big Data Processing** | ![PySpark](https://img.shields.io/badge/PySpark-4.0.2-E25A1C?style=flat-square&logo=apachespark&logoColor=white) ![Hadoop](https://img.shields.io/badge/HDFS-Directory%20Tiering-F97316?style=flat-square&logo=apachehadoop&logoColor=white) | Distributed cohort grouping (`mean`, `stddev`, `min`, `max`) & raw/processed storage layout |
| **Data Engineering** | ![Pandas](https://img.shields.io/badge/Pandas-2.3.3-150458?style=flat-square&logo=pandas&logoColor=white) ![OpenPyXL](https://img.shields.io/badge/OpenPyXL-3.1.5-217346?style=flat-square) ![UCI](https://img.shields.io/badge/ucimlrepo-UCI%20Datasets-E11D48?style=flat-square) | CSV ingestion, NaN imputation, label normalization & fallback aggregation |
| **Web API & Server** | ![Flask](https://img.shields.io/badge/Flask-3.1.3-881337?style=flat-square&logo=flask&logoColor=white) ![Python](https://img.shields.io/badge/Python-JSON%20Registry-3776AB?style=flat-square&logo=python&logoColor=white) | Dynamic domain metadata serving & real-time Z-score diagnostic profiling on port `5001` |
| **Visualization & UI** | ![Chart.js](https://img.shields.io/badge/Chart.js-Radar%20Chart-FF6384?style=flat-square&logo=chartdotjs&logoColor=white) ![CSS3](https://img.shields.io/badge/CSS3-Glassmorphism-1572B6?style=flat-square&logo=css3&logoColor=white) ![Font Awesome](https://img.shields.io/badge/Font%20Awesome-6.4-528DD7?style=flat-square&logo=fontawesome&logoColor=white) | Multi-axis radar overlays, dynamic clinical forms & σ-dev interpretation cards |

<div align="center">
  <img src="https://raw.githubusercontent.com/j-pushkaraj/j-pushkaraj/main/assets/divider.svg?v=3" width="100%" alt="" />
</div>

<a id="getting-started"></a>
## 🚀 Getting Started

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
  <img src="https://raw.githubusercontent.com/j-pushkaraj/j-pushkaraj/main/assets/divider.svg?v=3" width="100%" alt="" />
</div>

<a id="structure"></a>
## 📂 Project Structure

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
  <img src="https://raw.githubusercontent.com/j-pushkaraj/j-pushkaraj/main/assets/divider.svg?v=3" width="100%" alt="" />
</div>

<a id="clinical-domains"></a>
## 🧬 Clinical Domains, Z-Score Scale & Endpoints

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
  <img src="https://raw.githubusercontent.com/j-pushkaraj/j-pushkaraj/main/assets/divider.svg?v=3" width="100%" alt="" />
</div>

## 👤 Author & Credits

<div align="center">
  <strong>Pushkaraj Joshi</strong><br />
  <sub>Developed with Sanket Urade & Satyam Mishra • Guided by Prof. Pooja Korde (G.H. Raisoni College of Engineering and Management, Pune)</sub><br /><br />
  <a href="https://github.com/j-pushkaraj">
    <img src="https://img.shields.io/badge/GitHub-j--pushkaraj-e11d48?style=for-the-badge&logo=github&logoColor=white" alt="Pushkaraj Joshi GitHub" />
  </a>

  <br /><br />
  <img src="https://capsule-render.vercel.app/api?type=waving&color=0:881337,50:e11d48,100:f97316&height=110&section=footer" width="100%" alt="OncoTrend-Pro Footer" />
</div>

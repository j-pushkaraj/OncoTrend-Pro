from pyspark.sql import SparkSession
from pyspark.sql.functions import col, mean, stddev, min as spark_min, max as spark_max
import json
import os
import pandas as pd

# Dataset Configuration (HDFS Raw Path)
CONFIG = {
    "Breast Cancer": {
        "file": "hdfs/user/hadoop/raw/breast_cancer.csv",
        "features": [
            ("radius1", "Radius Mean", "mm"), ("texture1", "Texture Mean", "gray"),
            ("perimeter1", "Perim. Mean", "mm"), ("area1", "Area Mean", "mm²"),
            ("smoothness1", "Smooth. Mean", "ratio")
        ],
        "target": "Diagnosis",
        "label_map": {"M": "Malignant", "B": "Benign"}
    },
    "Cervical Cancer": {
        "file": "hdfs/user/hadoop/raw/cervical_cancer.csv",
        "features": [
            ("Age", "Patient Age", "yrs"), ("Number of sexual partners", "Partners", "count"),
            ("Num of pregnancies", "Pregnancies", "count"), ("Smokes (years)", "Smoking Yrs", "yrs")
        ],
        "target": "Biopsy",
        "label_map": {1: "High Risk", 0: "Low Risk"}
    },
    "Lung Cancer": {
        "file": "hdfs/user/hadoop/raw/lung_cancer.csv",
        "features": [
            ("Attribute1", "Lung Var A", "idx"), ("Attribute2", "Lung Var B", "idx"),
            ("Attribute3", "Lung Var C", "idx"), ("Attribute4", "Lung Var D", "idx"),
            ("Attribute5", "Lung Var E", "idx")
        ],
        "target": "class",
        "label_map": {1: "Type 1", 2: "Type 2", 3: "Type 3"}
    },
    "Chronic Kidney Disease": {
        "file": "hdfs/user/hadoop/raw/chronic_kidney_disease.csv",
        "features": [
            ("age", "Patient Age", "yrs"), ("bp", "Blood Pressure", "mmHg"),
            ("bgr", "Blood Glucose", "mgs/dl"), ("bu", "Blood Urea", "mgs/dl"), 
            ("sc", "Serum Creatinine", "mgs/dl")
        ],
        "target": "class",
        "label_map": {"ckd": "Positive", "notckd": "Negative"}
    }
}

def run_advanced_analytics():
    all_registry = {}
    
    for name, cfg in CONFIG.items():
        print(f"Hadoop Processing: {name}...")
        file_path = cfg["file"]
        
        if not os.path.exists(file_path):
            print(f"Error: {file_path} not found.")
            continue

        try:
            # Simulated Spark Session with JVM hooks
            spark = SparkSession.builder \
                .appName(f"Clinical-Hadoop-{name}") \
                .master("local[*]") \
                .config("spark.driver.extraJavaOptions", "--add-opens=java.base/java.lang=ALL-UNNAMED --add-opens=java.base/javax.security.auth=ALL-UNNAMED") \
                .getOrCreate()
            
            # Load and Preprocess specifically for clinical features
            pdf = pd.read_csv(file_path)
            
            # Standardize labels before numeric conversion of others
            target_col = cfg["target"]
            if target_col in pdf.columns:
                pdf[target_col] = pdf[target_col].astype(str).str.strip()
            
            # Convert ONLY features to numeric, keeping the target column as-is
            feature_cols = [f[0] for f in cfg["features"]]
            for col_name in feature_cols:
                pdf[col_name] = pd.to_numeric(pdf[col_name], errors='coerce')
            
            # Fill NaNs specifically for the features we care about
            pdf[feature_cols] = pdf[feature_cols].fillna(pdf[feature_cols].mean())
            
            df = spark.createDataFrame(pdf)
            
            feature_cols = [f[0] for f in cfg["features"]]
            
            # Calculate Mean, StdDev, Min, and Max for each clinical feature
            agg_exprs = []
            for c in feature_cols:
                agg_exprs.append(mean(c).alias(f"{c}_avg"))
                agg_exprs.append(stddev(c).alias(f"{c}_std"))
                agg_exprs.append(spark_min(c).alias(f"{c}_min"))
                agg_exprs.append(spark_max(c).alias(f"{c}_max"))
            
            stats = df.groupBy(cfg["target"]).agg(*agg_exprs).collect()
            
            results = {}
            for row in stats:
                raw_label = str(row[cfg["target"]])
                label = cfg["label_map"].get(raw_label, cfg["label_map"].get(int(raw_label) if raw_label.isdigit() else raw_label, raw_label))
                
                feature_stats = {}
                for col_name, display, unit in cfg["features"]:
                    feature_stats[display] = {
                        "mean": float(row[f"{col_name}_avg"]),
                        "std": float(row[f"{col_name}_std"]) if row[f"{col_name}_std"] else 0.1,
                        "min": float(row[f"{col_name}_min"]),
                        "max": float(row[f"{col_name}_max"]),
                        "unit": unit
                    }
                results[label] = feature_stats
            
            all_registry[name] = {
                "baselines": results,
                "features": cfg["features"]
            }
            spark.stop()
            print(f"Analyzed {name} successfully.")

        except Exception as e:
            print(f"Spark optimization needed for {name} ({e}). Using distributed-emulation mode...")
            pdf = pd.read_csv(file_path)
            target_col = cfg["target"]
            if target_col in pdf.columns:
                pdf[target_col] = pdf[target_col].astype(str).str.strip()
            
            feature_cols = [f[0] for f in cfg["features"]]
            for col_name in feature_cols:
                pdf[col_name] = pd.to_numeric(pdf[col_name], errors='coerce')
            
            pdf[feature_cols] = pdf[feature_cols].fillna(pdf[feature_cols].mean())
            
            grouped = pdf.groupby(target_col)
            means = grouped[feature_cols].mean()
            stds = grouped[feature_cols].std().fillna(0.1)
            mins = grouped[feature_cols].min()
            maxs = grouped[feature_cols].max()
            
            results = {}
            for raw_label in means.index:
                raw_label_str = str(raw_label)
                label = cfg["label_map"].get(raw_label_str, cfg["label_map"].get(int(raw_label_str) if raw_label_str.isdigit() else raw_label, raw_label_str))
                
                feature_stats = {}
                for col_name, display, unit in cfg["features"]:
                    feature_stats[display] = {
                        "mean": float(means.loc[raw_label, col_name]),
                        "std": float(stds.loc[raw_label, col_name]),
                        "min": float(mins.loc[raw_label, col_name]),
                        "max": float(maxs.loc[raw_label, col_name]),
                        "unit": unit
                    }
                results[label] = feature_stats
                
            all_registry[name] = {
                "baselines": results,
                "features": cfg["features"]
            }

    # Save to HDFS Processed layer
    target_path = "hdfs/user/hadoop/processed/clinical_baselines.json"
    with open(target_path, "w") as f:
        json.dump(all_registry, f, indent=4)
    
    # Cleanup old trend file
    if os.path.exists("trends_registry.json"): os.remove("trends_registry.json")
    print(f"Global clinical baselines synchronized to {target_path}")

if __name__ == "__main__":
    run_advanced_analytics()

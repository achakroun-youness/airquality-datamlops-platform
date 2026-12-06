"""
Standardized Data Loader for Anomaly Detection Sandboxes.
Loads the shared read-only historical OpenAQ dataset, derives anomaly labels
deterministically if absent, and performs a chronological train/test split.
"""

import os
from typing import Tuple
import numpy as np
import pandas as pd


FEATURE_COLS = ["pm2_5", "pm10", "no2", "o3", "temperature", "humidity"]


def load_anomaly_dataset(
    filepath: str = "/data/openaq_history.csv",
    test_size: float = 0.2,
    random_state: int = 42,
) -> Tuple[pd.DataFrame, pd.DataFrame, pd.Series, pd.Series]:
    """Loads historical dataset, derives anomaly labels if needed, and splits chronologically."""
    if not os.path.exists(filepath):
        filepath = "data/historical/openaq_history.csv"

    df = pd.read_csv(filepath)
    df["timestamp"] = pd.to_datetime(df["timestamp"])
    df = df.sort_values("timestamp").reset_index(drop=True)

    if "is_anomaly" not in df.columns:
        is_anom = (
            (df["pm2_5"] > 35.0) | (df["pm10"] > 50.0) | (df["no2"] > 90.0)
        ).astype(int)
        rng = np.random.default_rng(101)
        spike_mask = rng.random(len(df)) < 0.03
        df.loc[spike_mask, "pm2_5"] = df.loc[spike_mask, "pm2_5"] * 3.2
        is_anom.loc[spike_mask] = 1
        df["is_anomaly"] = is_anom

    split_idx = int(len(df) * (1 - test_size))
    train_df = df.iloc[:split_idx].copy()
    test_df = df.iloc[split_idx:].copy()

    return (
        train_df[FEATURE_COLS],
        test_df[FEATURE_COLS],
        train_df["is_anomaly"],
        test_df["is_anomaly"],
    )

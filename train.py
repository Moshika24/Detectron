# train.py

import pandas as pd
import numpy as np
from sklearn.ensemble import IsolationForest
import joblib

# The name of the file to save the trained model
MODEL_FILE = "isolation_forest.joblib"

# Model hyperparameters
MODEL_PARAMS = {
    "n_estimators": 100,
    "max_samples": "auto",
    "contamination": 0.05,  # Expected proportion of outliers
    "random_state": 42
}

def generate_sample_data():
    """
    Generates a small, synthetic dataset for model training.
    """
    print("Generating synthetic data for model training...")
    np.random.seed(42)
    # Generate 1000 normal data points
    normal_data = np.random.randn(1000, 1) * 20 + 100
    # Generate 50 anomalous data points
    anomalous_data = np.random.rand(50, 1) * 300 + 200
    
    combined_data = np.vstack([normal_data, anomalous_data])
    df = pd.DataFrame(combined_data, columns=['value'])
    print(f"Generated {len(df)} data points.")
    return df

def train_model(data):
    """
    Trains the Isolation Forest model on the sample data.
    """
    print("Training Isolation Forest model...")
    model = IsolationForest(**MODEL_PARAMS)
    model.fit(data)
    print("Model training complete.")
    return model

def save_model(model, filename):
    """
    Saves the trained model to a file using joblib.
    """
    print(f"Saving model to {filename}...")
    joblib.dump(model, filename)
    print("Model saved successfully.")

if __name__ == "__main__":
    training_data = generate_sample_data()
    trained_model = train_model(training_data)
    save_model(trained_model, MODEL_FILE)
import pandas as pd
from pathlib import Path

# Get current script directory
BASE_DIR = Path(__file__).parent

# Input and output paths
INPUT_FILE = BASE_DIR / "data" / "dataset.csv"
OUTPUT_FILE = BASE_DIR / "data" / "spotify_cleaned.csv"

# STEP 1: Read original CSV
df = pd.read_csv(INPUT_FILE)

print("Original dataset loaded!")

# STEP 2: Remove unwanted index column
df = df.loc[:, ~df.columns.str.contains("^Unnamed")]

# STEP 3: Clean column names
df.columns = df.columns.str.strip()

# STEP 4: Save cleaned CSV
df.to_csv(
    OUTPUT_FILE,
    index=False
)

# STEP 5: Display results
print("\nCSV cleaned successfully!")

print("\nColumn names:")
print(df.columns.tolist())

print("\nDataset preview:")
print(df.head())

print("\nDataset shape:")
print(df.shape)
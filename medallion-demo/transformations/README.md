# Healthcare Medallion Architecture Pipeline

## Overview
This pipeline implements a three-layer Medallion Architecture for healthcare data processing:
- **Bronze Layer**: Raw data ingestion from healthcare sources
- **Silver Layer**: Cleansed and validated data with quality checks
- **Gold Layer**: Business-level aggregates for analytics

## Data Source: Synthea Synthetic Patients

### Option 1: Use Sample Data (Current Setup)
The pipeline includes sample data generation for demo purposes.

### Option 2: Connect Real Synthea Data

#### Step 1: Generate Synthea Data
1. Download Synthea from: https://github.com/synthetichealth/synthea
2. Generate synthetic patient data:
   ```bash
   java -jar synthea-with-dependencies.jar -p 1000
   ```
3. This creates CSV files in `output/csv/` directory

#### Step 2: Upload to Unity Catalog Volume
1. Create a volume:
   ```sql
   CREATE VOLUME IF NOT EXISTS workspace.default.healthcare_raw;
   ```
2. Upload Synthea CSV files to the volume:
   - patients.csv
   - encounters.csv
   - observations.csv
   - medications.csv

#### Step 3: Update Pipeline Configuration
Modify the Bronze layer files to point to your volume:
```python
data_path = "/Volumes/workspace/default/healthcare_raw"
```

### Option 3: Databricks Marketplace
Search for "Healthcare" or "Synthea" datasets in Databricks Marketplace:
1. Navigate to: **Marketplace** → **Search "healthcare"**
2. Look for datasets like:
   - CMS Medicare Data
   - Healthcare Cost and Utilization Project (HCUP)
   - Synthetic healthcare datasets

## Pipeline Structure

```
transformations/
├── bronze/
│   ├── patients.py          # Ingest raw patient data
│   ├── encounters.py        # Ingest encounter records
│   ├── observations.py      # Ingest clinical observations
│   └── medications.py       # Ingest medication records
├── silver/
│   ├── patients_clean.py    # Validated patient data
│   ├── encounters_clean.py  # Validated encounters
│   ├── observations_clean.py # Validated observations
│   └── medications_clean.py # Validated medications
└── gold/
    ├── patient_summary.py   # Patient-level aggregates
    ├── encounter_stats.py   # Encounter statistics
    └── medication_adherence.py # Medication adherence metrics
```

## Data Quality Expectations

The Silver layer implements these quality checks:
- **Patients**: Valid IDs, birthdates, required fields
- **Encounters**: Valid patient references, encounter dates
- **Observations**: Valid measurement values, date ranges
- **Medications**: Valid patient references, medication codes

## Running the Pipeline

1. **Start Pipeline**: Click "Start" in the pipeline UI
2. **Monitor Progress**: View the pipeline graph and logs
3. **Query Results**: Access gold layer tables for analytics

## Git Integration

This pipeline is structured for Git version control:
1. Initialize repository: `git init`
2. Create dev branch: `git checkout -b dev`
3. Commit changes: `git add . && git commit -m "Initial pipeline"`
4. Push to remote: `git push origin dev`

## Pipeline Status

* ✅ **Bronze Layer**: 4 streaming tables created and validated
* ✅ **Silver Layer**: 4 validated tables with comprehensive data quality checks
* ✅ **Gold Layer**: 3 business aggregates for analytics
* ✅ **Code Validation**: Dry run passed successfully
* ⏳ **Pipeline Execution**: Ready to run full update

## Next Steps

1. ✅ **Pipeline Structure Complete** - All layers implemented and validated
2. **Run Full Pipeline Update** - Execute to materialize all tables
   ```
   Start pipeline update with fullRefresh=False
   ```
3. **Verify Results** - Query Gold tables:
   * `gold_patient_summary` - Patient 360° view
   * `gold_encounter_stats` - Operational metrics
   * `gold_medication_adherence` - Medication compliance
4. **Connect to Analytics** - Share Gold tables with BI tools
5. **Git Commit** - Version control complete pipeline
   ```bash
   git checkout -b dev
   git add .
   git commit -m "Complete healthcare medallion pipeline"
   git push origin dev
   ```

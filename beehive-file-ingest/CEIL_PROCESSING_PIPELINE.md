# CROCUS CEIL Data Processing Pipeline

This pipeline processes ceilometer data collected at CROCUS sites. It includes:

1. **Time Correction** of raw NetCDF files.
2. **Daily File Merging** into continuous daily NetCDF files with proper attributes.
3. **Automation** using cron and micromamba environments.

---

## 📁 Directory Structure

```text
crocus-code/
├── beehive-file-ingest/
│   ├── run_ceil_ingest.sh
│   ├── ceil_time_corrector.py       # Step 1: Fixes timestamps
│   ├── ceil_make_daily.py           # Step 2: Generates daily files
│   ├── ceil_ingest_jobs.yaml        # Job configuration
│   ├── logs/
│   └── run_ceil_ingest.out          # Log output from cron/nohup
└── ...

## ceil_ingest_jobs.yaml – Job Configuration File
``` yaml
jobs:
  - job: correct-cl61-w08d
    subfolder: /nfs/gce/projects/crocus/data/cl61-files/W08D-NEIU
    start_date: "2023-05-05"
    output_dir: /home/braut/gce-crocus/data/long-term-sites/neiu/neiu-ceilometer-a1
    output_prefix: crocus-neiu-ceil-a1-
    attributes:
      site_name: "W08D-NEIU"
      altitude: ""
      latitude: ""
      longitude: ""
      file_duration: "daily"
      data_contact: "Bhupendra Raut <braut@anl.gov>"
      Instrument_contact: "Paytsar Muradyan <pmuradyan@anl.gov>"
      source: "CROCUS Measurement Strategy"
      project: "Community Research on Climate and Urban Science (CROCUS) - an Urban Integrated Field Laboratory"
      data_policy: "Open data, adheres to FAIR principles"
      institution: "Argonne National Laboratory"
      funding_source: "U.S. DOE Office of Science, Biological and Environmental Research program"
      acknowledgment: "Supported by the U.S. DOE CROCUS project research activity..."
      data_version: "v1.1.0"
      file_version: ""
      doi: ""
```
## Step 1 – Time Correction

Script: ceil_time_corrector.py
- Adjusts erroneous 1970 timestamps using filename-derived time.
- Updates time variables in NetCDF file (root, monitoring, status groups).
- Skips already processed files using a log file.
- Supports a --dry-run mode for testing.

`python ceil_time_corrector.py --config ceil_ingest_jobs.yaml --dry-run`

### run_ceil_ingest.sh

Wrapper script to run both steps in sequence:
```bash
#!/bin/bash
echo "Starting CEIL ingest pipeline..."
source ~/micromamba/etc/profile.d/micromamba.sh
micromamba activate data
python ceil_time_corrector.py --config ceil_ingest_jobs.yaml
python ceil_make_daily.py --config ceil_ingest_jobs.yaml
echo "Pipeline finished."
```
Make it executable:
`chmod +x run_ceil_ingest.sh`

## ⏰ Cron Job Automation
Run Every Sunday at Midnight:
```cron
0 0 * * 0 bash -c 'source ~/micromamba/etc/profile.d/micromamba.sh && micromamba activate data && cd /home/braut/crocus-code/beehive-file-ingest && nohup bash run_ceil_ingest.sh > run_ceil_ingest.out 2>&1 &'
```
Every 2nd of the Month:
```cron
0 0 2 * * bash -c 'source ~/micromamba/etc/profile.d/micromamba.sh && micromamba activate data && cd /home/braut/crocus-code/beehive-file-ingest && nohup bash run_ceil_ingest.sh > run_ceil_ingest.out 2>&1 &'
```

```bash
bash -c 'source ~/micromamba/etc/profile.d/micromamba.sh && micromamba activate data && cd /home/braut/crocus-code/beehive-file-ingest && bash run_ceil_ingest.sh'
```

✅ Output

    Daily files saved as:
    /home/braut/gce-crocus/data/long-term-sites/neiu/neiu-ceilometer-a1/crocus-neiu-ceil-a1-YYYYMMDD-000000.nc

    Logs stored in: logs/ or run_ceil_ingest.out

🧼 Tips

    Ensure netCDF4, xarray, pandas, and pyyaml are installed in the environment.

    Use --dry-run to validate without writing files.

    Confirm input directories use YYYY/MM/DD structure.

    Add file_creation_date dynamically (already handled in script).








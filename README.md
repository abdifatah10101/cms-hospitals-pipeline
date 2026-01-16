# CMS Hospitals Pipeline (Python)

This script downloads CMS Provider Data datasets related to **Hospitals**, converts CSV column headers to `snake_case`, and saves cleaned output files.

## What it does
- Calls the CMS dataset API
- Filters datasets where `theme` includes "Hospital"
- Downloads CSV files in parallel
- Converts headers to `snake_case`
- Tracks dataset `modified` dates so it only re-downloads changed files

## How to run
```bash
python cms_hospitals_pipeline.py

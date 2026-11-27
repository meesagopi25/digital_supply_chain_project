# data/

Only **small reference / seed files** live in git. Raw Kaggle downloads and generated
landing files are written to Unity Catalog volumes and are **never committed** (see `.gitignore`).

| File | Purpose |
|------|---------|
| `reference/cell_product_line_map.csv` | Manufacturing cell -> plant, product line, target cycle time |
| `reference/product_type_map.csv` | Re-labels Kaggle product types to laptop / desktop / server lines |
| `reference/supplier_region_map.csv` | Supplier location -> owning procurement office region (drives the row filter). Synthetic assignment for the POC |

`src/notebooks/00_setup/02_seed_reference_data.py` copies these into
`/Volumes/<catalog>/raw/landing/reference/`.

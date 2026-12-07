# Student Data Management Pipeline (Python + MS SQL Server)

CSV files from several departments -> validate -> classify -> load into SQL Server,
with a quarantine table for bad rows and an audit log of every run.

## Setup
1. Install SQL Server (Express/Developer) and SSMS, plus an ODBC driver (17 or 18).
2. Run `schema_mssql.sql` in SSMS. It creates the `StudentWarehouse` database and tables.
3. `pip install -r requirements.txt`
4. Check your driver: `py -c "import pyodbc; print(pyodbc.drivers())"`
5. Set connection details if they differ from the defaults (PowerShell):
   ```
   $env:MSSQL_SERVER = "localhost\SQLEXPRESS"
   $env:MSSQL_DRIVER = "ODBC Driver 18 for SQL Server"
   ```

## Run
```
py pipeline_mssql.py              # reads data/*.csv
py pipeline_mssql.py a.csv b.csv  # or specific files
py -m pytest                      # unit tests (no database needed)
```

## Rules
- Uni ID `UID-####`, Registration No `REG-#######`, attendance 0-100.
- Exact duplicate rows across files are merged; conflicting duplicates are quarantined.
- A registration number already owned by another student is quarantined (not a crash).
- Tier: <50 Critical, <75 Warning, else Good.
- Status: Dropped stays Dropped; <50 or Suspended -> Suspended; <75 or Probation -> Probation; else Active.
- Re-running is safe: students are upserted with `MERGE`; each quarantined row is tied to its `run_id`.

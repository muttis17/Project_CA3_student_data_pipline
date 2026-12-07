IF DB_ID('StudentWarehouse') IS NULL
    CREATE DATABASE StudentWarehouse;
GO

USE StudentWarehouse;
GO

IF OBJECT_ID('dbo.pipeline_runs', 'U') IS NULL
BEGIN
    CREATE TABLE dbo.pipeline_runs (
        run_id            INT IDENTITY(1,1) PRIMARY KEY,
        run_timestamp     DATETIME2 NOT NULL,
        rows_extracted    INT       NOT NULL,
        rows_loaded       INT       NOT NULL,
        rows_quarantined  INT       NOT NULL
    );
END;
GO

IF OBJECT_ID('dbo.students', 'U') IS NULL
BEGIN
    CREATE TABLE dbo.students (
        uni_id           VARCHAR(20)   PRIMARY KEY,
        registration_no  VARCHAR(20)   NOT NULL UNIQUE,
        student_name     NVARCHAR(120) NOT NULL,
        attendance_pct   DECIMAL(5,2)  NOT NULL CHECK (attendance_pct BETWEEN 0 AND 100),
        raw_status       VARCHAR(20)   NOT NULL,
        attendance_tier  VARCHAR(20)   NOT NULL CHECK (attendance_tier IN ('Good', 'Warning', 'Critical')),
        computed_status  VARCHAR(20)   NOT NULL CHECK (computed_status IN ('Active', 'Probation', 'Suspended', 'Dropped')),
        updated_at       DATETIME2     NOT NULL
    );
END;
GO

IF OBJECT_ID('dbo.quarantine_records', 'U') IS NULL
BEGIN
    CREATE TABLE dbo.quarantine_records (
        quarantine_id        INT IDENTITY(1,1) PRIMARY KEY,
        run_id               INT           NULL REFERENCES dbo.pipeline_runs(run_id),
        raw_uni_id           VARCHAR(50)   NULL,
        raw_registration_no  VARCHAR(50)   NULL,
        raw_payload          NVARCHAR(MAX) NOT NULL,
        failure_reason       NVARCHAR(500) NOT NULL,
        quarantined_at       DATETIME2     NOT NULL
    );
END;
GO

CREATE OR ALTER VIEW dbo.vw_advisor_alerts AS
SELECT
    uni_id,
    student_name,
    attendance_pct,
    attendance_tier,
    computed_status,
    updated_at
FROM dbo.students
WHERE computed_status IN ('Probation', 'Suspended');
GO

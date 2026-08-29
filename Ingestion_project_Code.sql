-- =====================================================================================
-- STEP 1 : CONFIGURE SECURE STORAGE INTEGRATION
-- =====================================================================================
-- Purpose
-- -------
-- Create a Storage Integration to establish a secure trust relationship
-- between Snowflake and AWS S3.
--
-- Why Storage Integration?
-- ------------------------
-- Storage Integrations eliminate the need to embed AWS access keys
-- directly in SQL scripts, improving security, maintainability,
-- and compliance with enterprise security standards.
--
-- Architecture Flow
-- -----------------
-- Snowflake
--     ↕
-- Storage Integration
--     ↕
-- IAM Role
--     ↕
-- AWS S3 Bucket
--
-- Key Benefits
-- ------------
-- • Centralized access management
-- • Credential-free authentication
-- • Improved security and governance
-- • Simplified administration
--
-- Expected Outcome
-- ----------------
-- Snowflake can securely access objects stored in the configured
-- Amazon S3 bucket using the assigned IAM Role.
-- =====================================================================================

CREATE OR REPLACE STORAGE INTEGRATION AWS_S3_INT
TYPE = EXTERNAL_STAGE
STORAGE_PROVIDER = S3
ENABLED = TRUE
STORAGE_AWS_ROLE_ARN = 'arn:aws:iam::1945953*****:role/Snowflake_access'
STORAGE_ALLOWED_LOCATIONS = ('s3://snowflakeleaning/')
COMMENT = 'Storage Integration for Employee Data Ingestion';

-- Validation:
-- Verify that the Storage Integration was successfully created
-- and configured with the expected properties.

SHOW STORAGE INTEGRATIONS;

DESC INTEGRATION AWS_S3_INT;

-- =====================================================================================
-- AWS CONFIGURATION
-- =====================================================================================
-- Purpose:
-- Configure AWS resources required for secure communication between
-- Snowflake and Amazon S3.
--
-- Configuration Steps:
-- 1. Create the S3 bucket that will store source files.
-- 2. Create an IAM Role for Snowflake_access.
-- 3. Grant appropriate S3 permissions to the IAM Role.
-- 4. Configure the role ARN in Snowflake STORAGE_AWS_ROLE_ARN.
-- 5. Retrieve Snowflake-generated IAM User details STORAGE_AWS_IAM_USER_ARN.
-- 6. Establish the trust relationship in AWS.
--
-- Expected Outcome:
-- Snowflake can securely access files stored in Amazon S3.
-- =====================================================================================

/*
Example Trust Relationship

{
    "Version": "2012-10-17",
    "Statement": [
        {
            "Effect": "Allow",
            "Principal": {
                "AWS": "arn:aws:iam::<Snowflake_User>"
            },
            "Action": "sts:AssumeRole"
        }
    ]
}
*/

-- =====================================================================================
-- STEP 2 : DEFINE FILE FORMATS
-- =====================================================================================
-- Purpose
-- -------
-- Define how Snowflake should interpret incoming source files.
--
-- Why File Formats?
-- -----------------
-- File formats provide a reusable configuration layer that standardizes
-- data parsing during COPY INTO and Snowpipe operations.
--
-- CSV Configuration
-- -----------------
-- • Skip header row
-- • Use comma delimiter
-- • Support quoted text values
--
-- JSON Configuration
-- ------------------
-- • Parse hierarchical JSON structures
-- • Flatten outer JSON arrays
-- STRIP_OUTER_ARRAY - used array of json 
-- Expected Outcome
-- ----------------
-- Snowflake consistently interprets source data regardless of the
-- ingestion mechanism used.
-- =====================================================================================

CREATE OR REPLACE FILE FORMAT BRONZE.CSV_FORMAT
TYPE = CSV
SKIP_HEADER = 1
FIELD_DELIMITER = ','
FIELD_OPTIONALLY_ENCLOSED_BY = '"';

--Json file format
CREATE OR REPLACE FILE FORMAT BRONZE.JSON_FORMAT
TYPE = JSON
STRIP_OUTER_ARRAY = TRUE;

-- =====================================================================================
-- STEP 3 : CREATE EXTERNAL STAGES
-- =====================================================================================
-- Purpose
-- -------
-- Create external stages that provide Snowflake with access
-- to source files stored in Amazon S3.
--
-- What Is A Stage?
-- ----------------
-- A stage acts as a logical pointer to a storage location and is used
-- by Snowflake components such as COPY INTO and Snowpipe.
--
-- Design Consideration
-- --------------------
-- Although multiple datasets can share a single stage, separate stages
-- are created for Employee and Employee Address data to improve
-- maintainability, monitoring, and operational support.
--
-- Expected Outcome
-- ----------------
-- Snowflake can browse, validate, and ingest files stored within
-- the configured S3 locations.
-- =====================================================================================
CREATE OR REPLACE STAGE BRONZE.EMP_EXTERNAL_STAGE
URL = 's3://snowflakeleaning/employee/'
STORAGE_INTEGRATION = AWS_S3_INT;

CREATE OR REPLACE STAGE BRONZE.EMP_ADD_EXTERNAL_STAGE
URL = 's3://snowflakeleaning/employee_address/'
STORAGE_INTEGRATION = AWS_S3_INT;



-- Validation:
-- Confirm that Snowflake can access the stage and list
-- files available in the configured S3 location.

LIST @EMP_EXTERNAL_STAGE;
LIST @EMP_ADD_EXTERNAL_STAGE;

-- =====================================================================================
-- STEP 4 : CONFIGURE SNOWPIPE FOR AUTO INGESTION
-- =====================================================================================
-- Purpose
-- -------
-- Enable event-driven and automated ingestion of files arriving in S3.
--
-- How Snowpipe Works
-- ------------------
-- 1. New file is uploaded to Amazon S3.
-- 2. S3 Event Notification is triggered.
-- 3. Notification is sent to Snowflake.
-- 4. Snowpipe automatically executes COPY INTO.
-- 5. Data is loaded into the Bronze layer.
--
-- Benefits
-- --------
-- • Near real-time ingestion
-- • Reduced operational effort
-- • Automatic scalability
-- • Event-driven architecture
--
-- Expected Outcome
-- ----------------
-- Newly arrived CSV and JSON files are automatically loaded into
-- Bronze tables without manual intervention.
-- =====================================================================================

CREATE OR REPLACE PIPE BRONZE.EMPLOYEE_PIPE
AUTO_INGEST = TRUE
AS
COPY INTO BRONZE.EMPLOYEE
(
    EMPLOYEE_ID,
    EMPLOYEE_NAME,
    EMAIL_ID,
    PHONE_NUMBER,
    GENDER,
    DATE_OF_BIRTH,
    DATE_OF_JOINING,
    DESIGNATION,
    DEPARTMENT,
    SALARY,
    SOURCE_FILE_NAME,
    LOAD_TIMESTAMP
)
FROM
(
    SELECT
        $1::NUMBER,
        $2::STRING,
        $3::STRING,
        $4::STRING,
        $5::STRING,
        TO_DATE($6,'YYYY-MM-DD'),
        TO_DATE($7,'YYYY-MM-DD'),
        $8::STRING,
        $9::STRING,
        $10::NUMBER(12,2),
        METADATA$FILENAME,
        CURRENT_TIMESTAMP()
    FROM @EMP_EXTERNAL_STAGE
)
FILE_FORMAT = CSV_FORMAT
PATTERN = '.*\.csv'
ON_ERROR = 'CONTINUE';


-- Json Pipe 
CREATE OR REPLACE PIPE BRONZE.EMPLOYEE_ADDRESS_PIPE
AUTO_INGEST = TRUE
AS
COPY INTO BRONZE.EMPLOYEE_ADDRESS
(
    EMPLOYEE_ID,
    ADDRESS_RAW,
    SOURCE_FILE,
    LOAD_TS
)
FROM
(
    SELECT
        $1:EMPLOYEE_ID::NUMBER,
        $1:ADDRESS,
        METADATA$FILENAME,
        CURRENT_TIMESTAMP()
    FROM @EMP_ADD_EXTERNAL_STAGE
)
FILE_FORMAT = (FORMAT_NAME = BRONZE.JSON_FORMAT)
PATTERN = '.*\.json'
ON_ERROR = 'CONTINUE';


-- =====================================================================================
-- STEP 5 : VALIDATE SNOWPIPE CONFIGURATION
-- =====================================================================================
-- Purpose:
-- Verify that Snowpipe was successfully created and is available
-- for automated ingestion.
--
-- Expected Outcome:
-- The pipe appears in the schema and is ready for activation.
-- =====================================================================================

SHOW PIPES IN SCHEMA BRONZE ;

-- =====================================================================================
-- STEP 6 : RETRIEVE NOTIFICATION CHANNEL
-- =====================================================================================
-- Purpose:
-- Obtain the Snowflake-generated notification endpoint that will
-- be used by AWS S3 Event Notifications.
--
-- Why This Is Required:
-- Snowpipe relies on event-driven notifications to detect
-- newly arrived files.
--
-- Expected Outcome:
-- Notification channel details are available for AWS configuration.
-- =================================================================

DESC PIPE BRONZE.BRONZE_EMPLOYEE_PIPE;

-- =====================================================================================
-- AWS EVENT NOTIFICATION CONFIGURATION
-- =====================================================================================
-- Purpose:
-- Configure Amazon S3 to notify Snowflake whenever new files are
-- uploaded into the source bucket.
--
-- Configuration Steps:
-- 1. Retrieve the notification channel from Snowflake.
-- 2. Open the AWS S3 bucket configuration.
-- 3. Create a new Event Notification.
-- 4. Select Object Created events.
-- 5. Configure SQS as the destination.
-- 6. Associate the Snowflake notification channel.
--
-- Expected Outcome:
-- New files uploaded to S3 automatically trigger Snowpipe ingestion.
-- =====================================================================================

-- =====================================================================================
-- STEP 7 : LOAD HISTORICAL FILES (OPTIONAL)
-- =====================================================================================
-- Purpose:
-- Instruct Snowpipe to load files that already existed in the stage
-- before pipe creation.
--
-- Why This Is Required:
-- Snowpipe automatically processes only newly detected files.
-- Historical files may require manual refresh.
--
-- Expected Outcome:
-- Previously available files are queued and loaded by Snowpipe.
-- =====================================================================================

ALTER PIPE BRONZE.EMPLOYEE_PIPE REFRESH;

ALTER PIPE BRONZE.EMPLOYEE_ADDRESS_PIPE REFRESH;

-- =====================================================================================
-- STEP 8 : MONITOR SNOWPIPE HEALTH
-- =====================================================================================
-- Purpose:
-- Verify the operational status of Snowpipe and identify
-- any ingestion issues.
--
-- Expected Outcome:
-- Pipe status information is returned successfully.
-- =====================================================================================

SELECT SYSTEM$PIPE_STATUS('BRONZE.EMPLOYEE_PIPE');

SELECT SYSTEM$PIPE_STATUS('BRONZE.EMPLOYEE_ADDRESS_PIPE');

-- =====================================================================================
-- STEP 9 : VALIDATE AUTOMATED DATA INGESTION
-- =====================================================================================
-- Purpose:
-- Confirm that Snowpipe successfully loaded records into
-- the Bronze layer.
--
-- Expected Outcome:
-- Newly uploaded files are reflected in the target table.
-- ======================================================================================

SELECT * FROM BRONZE.EMPLOYEE;

SELECT * FROM BRONZE.EMPLOYEE_ADDRESS;

-- Monitoring:
-- Review Snowpipe load history to validate processed files,
-- load times, and ingestion status.


SELECT *
FROM TABLE(
    INFORMATION_SCHEMA.COPY_HISTORY(
        TABLE_NAME => 'EMPLOYEE',
        START_TIME => DATEADD('DAY', -7, CURRENT_TIMESTAMP())
    )
)
ORDER BY LAST_LOAD_TIME DESC;

-- address data
SELECT *
FROM TABLE(
    INFORMATION_SCHEMA.COPY_HISTORY(
        TABLE_NAME => 'EMPLOYEE_ADDRESS',
        START_TIME => DATEADD('DAY', -7, CURRENT_TIMESTAMP())
    )
)
ORDER BY LAST_LOAD_TIME DESC;

-- =====================================================================================
-- STEP 10 : CREATE CDC STREAMS
-- =====================================================================================
-- Purpose
-- -------
-- Enable Change Data Capture (CDC) on Bronze tables.
--
-- What Does A Stream Track?
-- -------------------------
-- • Inserts
-- • Updates
-- • Deletes
--
-- Important Note
-- --------------
-- Streams do not physically store data.
-- They maintain transactional change tracking metadata that enables
-- downstream incremental processing.
--
-- Why Streams?
-- ------------
-- Streams eliminate the need to repeatedly scan entire source tables,
-- improving performance and reducing processing costs.
--
-- Expected Outcome
-- ----------------
-- Newly loaded Bronze records become available for incremental
-- processing by downstream Tasks.
-- =====================================================================================

CREATE OR REPLACE STREAM SILVER.EMPLOYEE_STREAM
ON TABLE BRONZE.EMPLOYEE;


CREATE OR REPLACE STREAM SILVER.EMPLOYEE_ADDRESS_STREAM
ON TABLE BRONZE.EMPLOYEE_ADDRESS;

SHOW STREAMS;

-- Validation:
-- Determine whether the stream currently contains
-- unconsumed CDC records.

SELECT SYSTEM$STREAM_HAS_DATA('Silver.EMPLOYEE_STREAM');


SELECT SYSTEM$STREAM_HAS_DATA('Silver.EMPLOYEE_ADDRESS_STREAM');


-- Validation:
-- Review raw records currently available in the Bronze layer.
SELECT * FROM BRONZE.EMPLOYEE;
SELECT * FROM BRONZE.EMPLOYEE_ADDRESS;

-- Validation:
-- Review incremental records currently tracked by the stream.
SELECT * FROM Silver.EMPLOYEE_STREAM;
SELECT * FROM Silver.EMPLOYEE_ADDRESS_STREAM;

-- =====================================================================================
-- STEP 11 : AUTOMATE CDC PROCESSING USING TASKS
-- =====================================================================================
-- Purpose
-- -------
-- Automatically process incremental changes captured by Streams
-- and synchronize data into the Silver layer.
--
-- Task Execution Flow
-- -------------------
-- ROOT_TASK
--      │
--      ├── TASK_EMPLOYEE_CDC
--      │
--      └── TASK_EMPLOYEE_ADDRESS_CDC
--                 │
--                 ▼
--         EMPLOYEE_DETAIL_TASK
--
-- Processing Logic
-- ----------------
-- • Read unconsumed stream records
-- • Apply CDC logic using MERGE operations
-- • Insert new records
-- • Update existing records
-- • Maintain a clean Silver-layer dataset
--
-- Expected Outcome
-- ----------------
-- Silver tables remain synchronized with Bronze tables through
-- automated incremental processing.
-- =====================================================================================

-- Create the Root task

CREATE OR REPLACE TASK SILVER.ROOT_TASK
WAREHOUSE = INGESTION_WH
SCHEDULE = '1 MINUTE'
AS
SELECT CURRENT_TIMESTAMP();

-- TAsk for CSv files

CREATE OR REPLACE TASK SILVER.TASK_EMPLOYEE_CDC
WAREHOUSE = INGESTION_WH
AFTER SILVER.ROOT_TASK
WHEN SYSTEM$STREAM_HAS_DATA ('SILVER.EMPLOYEE_STREAM')

AS
MERGE INTO SILVER.EMPLOYEE T
USING
( SELECT * FROM SILVER.EMPLOYEE_STREAM) S
    ON T.EMPLOYEE_ID = S.EMPLOYEE_ID

WHEN MATCHED THEN UPDATE SET
    T.EMPLOYEE_NAME    = S.EMPLOYEE_NAME,
    T.EMAIL_ID         = S.EMAIL_ID,
    T.PHONE_NUMBER      = S.PHONE_NUMBER,
    T.GENDER            = S.GENDER,
    T.DATE_OF_BIRTH     = S.DATE_OF_BIRTH,
    T.DATE_OF_JOINING   = S.DATE_OF_JOINING,
    T.DESIGNATION       = S.DESIGNATION,
    T.DEPARTMENT        = S.DEPARTMENT,
    T.SALARY            = S.SALARY,
    T.SOURCE_FILE_NAME  = S.SOURCE_FILE_NAME,
    T.LOAD_TIMESTAMP    = S.LOAD_TIMESTAMP

WHEN NOT MATCHED THEN
INSERT
(
    EMPLOYEE_ID,
    EMPLOYEE_NAME,
    EMAIL_ID,
    PHONE_NUMBER,
    GENDER,
    DATE_OF_BIRTH,
    DATE_OF_JOINING,
    DESIGNATION,
    DEPARTMENT,
    SALARY,
    SOURCE_FILE_NAME,
    LOAD_TIMESTAMP
)
VALUES
(
    S.EMPLOYEE_ID,
    S.EMPLOYEE_NAME,
    S.EMAIL_ID,
    S.PHONE_NUMBER,
    S.GENDER,
    S.DATE_OF_BIRTH,
    S.DATE_OF_JOINING,
    S.DESIGNATION,
    S.DEPARTMENT,
    S.SALARY,
    S.SOURCE_FILE_NAME,
    S.LOAD_TIMESTAMP
);

-- Json task to laod the CDC data 


CREATE OR REPLACE TASK SILVER.TASK_EMPLOYEE_ADDRESS_CDC
WAREHOUSE = INGESTION_WH
AFTER SILVER.ROOT_TASK
WHEN SYSTEM$STREAM_HAS_DATA ('SILVER.EMPLOYEE_ADDRESS_STREAM')
AS
MERGE INTO SILVER.EMPLOYEE_ADDRESS TGT
USING (
    SELECT
        EMPLOYEE_ID,
        ADDRESS_RAW:HOUSE_NO::STRING AS HOUSE_NO,
        ADDRESS_RAW:STREET::STRING   AS STREET,
        ADDRESS_RAW:AREA::STRING     AS AREA,
        ADDRESS_RAW:CITY::STRING     AS CITY,
        ADDRESS_RAW:STATE::STRING    AS STATE,
        ADDRESS_RAW:PINCODE::STRING  AS PINCODE,
        ADDRESS_RAW:COUNTRY::STRING  AS COUNTRY,
        SOURCE_FILE,
        LOAD_TS
    FROM SILVER.EMPLOYEE_ADDRESS_STREAM
) SRC
ON TGT.EMPLOYEE_ID = SRC.EMPLOYEE_ID
WHEN MATCHED THEN
UPDATE SET
    HOUSE_NO    = SRC.HOUSE_NO,
    STREET      = SRC.STREET,
    AREA        = SRC.AREA,
    CITY        = SRC.CITY,
    STATE       = SRC.STATE,
    PINCODE     = SRC.PINCODE,
    COUNTRY     = SRC.COUNTRY,
    SOURCE_FILE = SRC.SOURCE_FILE,
    LOAD_TS     = SRC.LOAD_TS
WHEN NOT MATCHED THEN
INSERT (
    EMPLOYEE_ID,
    HOUSE_NO,
    STREET,
    AREA,
    CITY,
    STATE,
    PINCODE,
    COUNTRY,
    SOURCE_FILE,
    LOAD_TS
)
VALUES (
    SRC.EMPLOYEE_ID,
    SRC.HOUSE_NO,
    SRC.STREET,
    SRC.AREA,
    SRC.CITY,
    SRC.STATE,
    SRC.PINCODE,
    SRC.COUNTRY,
    SRC.SOURCE_FILE,
    SRC.LOAD_TS
);



-- Validation:
-- Verify task creation and operational status.
SHOW TASKS in Schema SILVER

-- =====================================================================================
-- STEP 12 : ENABLE CDC AUTOMATION
-- =====================================================================================
-- Purpose:
-- Activate the scheduled task to begin automated CDC processing.
--
-- Why This Is Required:
-- Tasks are created in a suspended state by default and must be resumed
-- before execution.
--
-- Expected Outcome:
-- Incremental processing starts automatically whenever new data arrives.
-- =====================================================================================

ALTER TASK SILVER.TASK_EMPLOYEE_CDC RESUME;

DESCRIBE TASK SILVER.TASK_EMPLOYEE_CDC;

ALTER TASK SILVER.TASK_EMPLOYEE_ADDRESS_CDC RESUME;

DESCRIBE TASK SILVER.TASK_EMPLOYEE_ADDRESS_CDC;

-- Validation:
-- Review the Silver table and confirm CDC records
-- have been processed successfully.

SELECT * FROM SILVER.EMPLOYEE;

SELECT * FROM SILVER.EMPLOYEE_ADDRESS;

-- Monitoring:
-- Review task execution history, run times, and execution status.

SELECT *
FROM TABLE(
    INFORMATION_SCHEMA.TASK_HISTORY(
        TASK_NAME => 'TASK_EMPLOYEE_CDC'
    )
)
ORDER BY SCHEDULED_TIME DESC;


SELECT *
FROM TABLE(
    INFORMATION_SCHEMA.TASK_HISTORY(
        TASK_NAME => 'TASK_EMPLOYEE_ADDRESS_CDC'
    )
)
ORDER BY SCHEDULED_TIME DESC;


--suspend the TASK to creat the new taske
ALTER TASK INGESTION_PROJECT.SILVER.ROOT_TASK  SUSPEND;
ALTER TASK INGESTION_PROJECT.SILVER.TASK_EMPLOYEE_CDC SUSPEND;
ALTER TASK INGESTION_PROJECT.SILVER.TASK_EMPLOYEE_ADDRESS_CDC SUSPEND;
ALTER TASK INGESTION_PROJECT.SILVER.EMPLOYEE_DETAIL_TASK  SUSPEND;


-- =====================================================================================
-- STEP 13 : BUILD GOLD LAYER BUSINESS VIEW
-- =====================================================================================
-- Purpose
-- -------
-- Combine employee master data and employee address information
-- into a single business-ready dataset.
--
-- Business Objective
-- ------------------
-- Provide a consolidated employee view that can be consumed by:
--
-- • Reporting tools
-- • Dashboards
-- • Analytics workloads
-- • Data consumers
--
-- Data Sources
-- ------------
-- SILVER.EMPLOYEE
-- SILVER.EMPLOYEE_ADDRESS
--
-- Expected Outcome
-- ----------------
-- GOLD.EMPLOYEE_DETAIL contains a curated and analytics-ready
-- employee dataset for downstream consumption.
-- =====================================================================================
CREATE OR REPLACE TASK SILVER.EMPLOYEE_DETAIL_TASK
WAREHOUSE = INGESTION_WH
AFTER SILVER.TASK_EMPLOYEE_CDC,
      SILVER.TASK_EMPLOYEE_ADDRESS_CDC
AS
INSERT INTO GOLD.EMPLOYEE_DETAIL (
    EMPLOYEE_ID,
    EMPLOYEE_NAME,
    EMAIL_ID,
    PHONE_NUMBER,
    GENDER,
    DATE_OF_BIRTH,
    DATE_OF_JOINING,
    DESIGNATION,
    DEPARTMENT,
    SALARY,
    CITY
)
SELECT
    s1.EMPLOYEE_ID,
    s1.EMPLOYEE_NAME,
    s1.EMAIL_ID,
    s1.PHONE_NUMBER,
    s1.GENDER,
    s1.DATE_OF_BIRTH,
    s1.DATE_OF_JOINING,
    s1.DESIGNATION,
    s1.DEPARTMENT,
    s1.SALARY,
    s2.CITY,
    
FROM SILVER.EMPLOYEE s1
INNER JOIN SILVER.EMPLOYEE_ADDRESS s2
    ON s1.EMPLOYEE_ID = s2.EMPLOYEE_ID;
	
	

--check the task created 

Show Tasks in Schema SILVER


-- Rsume the  Tasks

ALTER TASK SILVER.EMPLOYEE_DETAIL_TASK RESUME;

ALTER TASK SILVER.TASK_EMPLOYEE_CDC RESUME;
ALTER TASK SILVER.TASK_EMPLOYEE_ADDRESS_CDC RESUME;

ALTER TASK SILVER.ROOT_TASK RESUME;


DESCRIBE TASK SILVER.EMPLOYEE_DETAIL_TASK;

DESCRIBE TASK SILVER.TASK_EMPLOYEE_CDC;

DESCRIBE TASK SILVER.TASK_EMPLOYEE_ADDRESS_CDC;

DESCRIBE TASK SILVER.ROOT_TASK;


-- DAta in Final Gold layer 
Select * from Gold.EMPLOYEE_DETAIL


--MAsking Poluy 
CREATE OR REPLACE MASKING POLICY FEMALE_PHONE_NUMBER_MASK_POLICY
AS (PHONE_NUMBER STRING, GENDER STRING)
RETURNS STRING ->
CASE
    WHEN CURRENT_ROLE() = 'ACCOUNTADMIN'
        THEN PHONE_NUMBER
    WHEN UPPER(GENDER) IN ('FEMALE', 'F')
        THEN CONCAT('XXXXXX', RIGHT(PHONE_NUMBER, 4))
    ELSE PHONE_NUMBER
END;


--apply to table 
ALTER TABLE GOLD.EMPLOYEE_DETAIL
MODIFY COLUMN PHONE_NUMBER
SET MASKING POLICY FEMALE_PHONE_NUMBER_MASK_POLICY
USING (PHONE_NUMBER, GENDER);

-- veryfy the Policy aatched 
DESC TABLE GOLD.EMPLOYEE_DETAIL;

USE ROLE SYSADMIN;

SELECT CURRENT_ROLE();

SELECT * FROM GOLD.EMPLOYEE_DETAIL;

USE ROLE ACCOUNTADMIN;

/*
-- remove MAsking
ALTER TABLE GOLD.EMPLOYEE_DETAIL
MODIFY COLUMN PHONE_NUMBER
UNSET MASKING POLICY;
*/

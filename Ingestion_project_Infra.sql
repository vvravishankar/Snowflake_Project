/******************************************************************************************
PROJECT NAME      : INGESTION_PROJECT
AUTHOR            : Ravi Shankar
VERSION           : 2.0

DESCRIPTION
-----------
End-to-end Snowflake Data Engineering project demonstrating:

• AWS S3 Integration
• Snowpipe Auto Ingestion
• CDC using Streams
• Task Based Orchestration
• Bronze Layer
• Silver Layer
• Gold Layer
• JSON Processing
• Dynamic Data Masking

ARCHITECTURE
------------
AWS S3
  ↓
External Stage
  ↓
Snowpipe
  ↓
Bronze
  ↓
Stream
  ↓
Silver
  ↓
Task
  ↓
Gold

******************************************************************************************/

-- =====================================================================================
-- STEP 1 : CREATE DATABASE
-- =====================================================================================
-- Purpose:
-- Create a dedicated database to host all objects required for the
-- ingestion project, including schemas, tables, streams, and tasks.
--
-- Expected Outcome:
-- A centralized database environment is created for the end-to-end pipeline.
-- =====================================================================================

CREATE OR REPLACE DATABASE  INGESTION_PROJECT;

USE DATABASE INGESTION_PROJECT;
-- =====================================================================================
-- STEP 2 : CREATE SCHEMAS
-- =====================================================================================
-- Purpose:
-- Create logical layers following the Medallion Architecture.
--
-- BRONZE Layer:
-- Stores raw data exactly as received from the source system.
--
-- SILVER Layer:
-- Stores cleaned, transformed  data.
--
-- GOLD Layer:
-- Stores business-ready data.
--
-- Expected Outcome:
-- Data is organized into distinct processing layers.
-- =====================================================================================

CREATE OR REPLACE SCHEMA BRONZE;
CREATE OR REPLACE SCHEMA SILVER;
CREATE OR REPLACE SCHEMA GOLD;

-- =====================================================================================
-- STEP 3 : CREATE WAREHOUSE
-- =====================================================================================
-- Purpose:
-- Create a compute warehouse that will execute data loading,
-- stream processing, and task operations.
--
-- Expected Outcome:
-- Snowflake has dedicated compute resources available for the project.
-- =====================================================================================

CREATE OR REPLACE WAREHOUSE INGESTION_WH
WITH
WAREHOUSE_SIZE = 'XSMALL'
AUTO_SUSPEND = 60
AUTO_RESUME = TRUE;

USE WAREHOUSE INGESTION_WH;
-- =====================================================================================
-- STEP 4 : CREATE BRONZE TABLE
-- =====================================================================================
-- Purpose:
-- Create the raw employee table that receives data directly from AWS S3.
--
-- Audit Columns:
-- SOURCE_FILE_NAME : Tracks the source file loaded into Snowflake.
-- LOAD_TIMESTAMP   : Captures the ingestion timestamp.
--
-- Expected Outcome:
-- A persistent landing table is available for storing raw source data.
-- =====================================================================================

USE SCHEMA BRONZE;

CREATE OR REPLACE TABLE BRONZE.EMPLOYEE
(
    EMPLOYEE_ID         NUMBER(10,0) NOT NULL,
    EMPLOYEE_NAME       VARCHAR(100),
    EMAIL_ID            VARCHAR(255),
    PHONE_NUMBER        VARCHAR(20),
    GENDER              VARCHAR(20),
    DATE_OF_BIRTH       DATE,
    DATE_OF_JOINING     DATE,
    DESIGNATION         VARCHAR(100),
    DEPARTMENT          VARCHAR(100),
    SALARY              NUMBER(12,2),

    -- Audit Columns
    SOURCE_FILE_NAME    VARCHAR(500),
    LOAD_TIMESTAMP      TIMESTAMP_NTZ
);

-- Create the Json Table 
CREATE OR REPLACE TABLE BRONZE.EMPLOYEE_ADDRESS (
    EMPLOYEE_ID    NUMBER,
    ADDRESS_RAW    VARIANT,
    -- Audit Columns
    SOURCE_FILE    STRING,
    LOAD_TS        TIMESTAMP_NTZ DEFAULT CURRENT_TIMESTAMP()
);

-- =====================================================================================
-- STEP 5 : CREATE SILVER TABLE
-- =====================================================================================
-- Purpose:
-- Store the latest business-ready version of employee records.
--
-- Why This Layer Exists:
-- The Silver layer provides a clean and consolidated view that can
-- be consumed by analytics, reporting, and downstream applications.
--
-- Expected Outcome:
-- A curated employee table is available for data consumers.
-- =====================================================================================


USE SCHEMA SILVER;

CREATE OR REPLACE TABLE SILVER.EMPLOYEE
(
    EMPLOYEE_ID         NUMBER(10,0),
    EMPLOYEE_NAME       VARCHAR(100),
    EMAIL_ID            VARCHAR(255),
    PHONE_NUMBER        VARCHAR(20),
    GENDER              VARCHAR(20),
    DATE_OF_BIRTH       DATE,
    DATE_OF_JOINING     DATE,
    DESIGNATION         VARCHAR(100),
    DEPARTMENT          VARCHAR(100),
    SALARY              NUMBER(12,2),
	-- Audit Columns
    SOURCE_FILE_NAME    VARCHAR(500),
    LOAD_TIMESTAMP      TIMESTAMP_NTZ
);
-- Json DATE_PART
CREATE OR REPLACE TABLE SILVER.EMPLOYEE_ADDRESS (
    EMPLOYEE_ID    NUMBER(38,0),
    HOUSE_NO       STRING,
    STREET         STRING,
    AREA           STRING,
    CITY           STRING,
    STATE          STRING,
    PINCODE        STRING,
    COUNTRY        STRING,
    SOURCE_FILE    STRING,
    LOAD_TS        TIMESTAMP_NTZ
);


-- =====================================================================================
-- STEP 6 : CREATE GOLD TABLE
-- =====================================================================================
-- Purpose:
-- Store the latest business-ready version of employee records.
--
-- Why This Layer Exists:
-- The Gold layer provides a clean and consolidated view that can
-- be consumed by analytics, reporting, and downstream applications.
--
-- Expected Outcome:
-- A curated employee table is available for data consumers.
-- =====================================================================================

USE SCHEMA GOLD;

CREATE OR REPLACE TABLE GOLD.EMPLOYEE_DETAIL (
    EMPLOYEE_ID        NUMBER,
    EMPLOYEE_NAME      VARCHAR(100),
    EMAIL_ID           VARCHAR(255),
    PHONE_NUMBER       VARCHAR(20),
    GENDER             VARCHAR(10),
    DATE_OF_BIRTH      DATE,
    DATE_OF_JOINING    DATE,
    DESIGNATION        VARCHAR(100),
    DEPARTMENT         VARCHAR(100),
    SALARY             NUMBER(12,2),
    CITY               VARCHAR(100)
);

# ==============================================================================
# AWS Glue Data Catalog - Table Definitions for Medallion Lakehouse & Published
# ==============================================================================

locals {
  # Silver Layer Delta Tables
  silver_tables = {
    "pv_measurements"    = "silver/pv_measurements"
    "silver_dedup"       = "silver/deduplicated"
    "silver_enriched"    = "silver/enriched"
    "nsrdb_hourly"       = "silver/nsrdb_hourly"
    "nasa_power_hourly"  = "silver/nasa_power_hourly"
    "eia_generation"     = "silver/eia_generation"
    "eia_retail_rates"   = "silver/eia_retail_rates"
  }

  # Gold Layer Dimensional Delta Tables
  gold_dimension_tables = {
    "dim_site"                     = "gold/dimensions/dim_site"
    "dim_equipment"                = "gold/dimensions/dim_equipment"
    "dim_system"                   = "gold/dimensions/dim_system"
    "dim_source"                   = "gold/dimensions/dim_source"
    "dim_geography"                = "gold/dimensions/dim_geography"
    "dim_weather_location"         = "gold/dimensions/dim_weather_location"
    "bridge_site_weather_location" = "gold/dimensions/bridge_site_weather_location"
  }

  # Gold Layer Fact Delta Tables
  gold_fact_tables = {
    "fact_plant_daily"             = "gold/facts/fact_plant_daily"
    "fact_generation_interval"     = "gold/facts/fact_generation_interval"
    "fact_weather_hourly"          = "gold/facts/fact_weather_hourly"
    "fact_energy_loss"             = "gold/facts/fact_energy_loss"
    "fact_equipment_performance"   = "gold/facts/fact_equipment_performance"
    "fact_eia_state_monthly"       = "gold/facts/fact_eia_state_monthly"
    "fact_utility_rates_monthly"   = "gold/facts/fact_utility_rates_monthly"
    "lineage_bridge"               = "gold/lineage/bridge"
  }

  # Published Serving Parquet Datasets (Athena / Redshift Spectrum)
  published_tables = {
    "pub_fact_plant_daily"           = "gold/published/fact_plant_daily/latest/data"
    "pub_fact_generation_interval"   = "gold/published/fact_generation_interval/latest/data"
    "pub_fact_weather_hourly"        = "gold/published/fact_weather_hourly/latest/data"
    "pub_fact_eia_state_monthly"     = "gold/published/fact_eia_state_monthly/latest/data"
    "pub_fact_equipment_performance" = "gold/published/fact_equipment_performance/latest/data"
  }
}

# ------------------------------------------------------------------------------
# 1. Silver Layer Delta Tables Registration
# ------------------------------------------------------------------------------
resource "aws_glue_catalog_table" "silver_delta" {
  for_each      = local.silver_tables
  name          = each.key
  database_name = "${local.catalog_databases[2]}_${var.environment}" # solar_silver_prod
  table_type    = "EXTERNAL_TABLE"

  parameters = {
    "spark.sql.sources.provider" = "delta"
    "classification"             = "delta"
  }

  storage_descriptor {
    location      = "s3://${aws_s3_bucket.prod_bucket.id}/${each.value}/"
    input_format  = "org.apache.hadoop.mapred.SequenceFileInputFormat"
    output_format = "org.apache.hadoop.hive.ql.io.HiveSequenceFileOutputFormat"

    ser_de_info {
      name                  = "DeltaSerDe"
      serialization_library = "org.apache.hadoop.hive.serde2.lazy.LazySimpleSerDe"
    }
  }

  depends_on = [aws_glue_catalog_database.dbs]
}

# ------------------------------------------------------------------------------
# 2. Gold Dimensional Delta Tables Registration
# ------------------------------------------------------------------------------
resource "aws_glue_catalog_table" "gold_dimensions" {
  for_each      = local.gold_dimension_tables
  name          = each.key
  database_name = "${local.catalog_databases[3]}_${var.environment}" # solar_gold_prod
  table_type    = "EXTERNAL_TABLE"

  parameters = {
    "spark.sql.sources.provider" = "delta"
    "classification"             = "delta"
  }

  storage_descriptor {
    location      = "s3://${aws_s3_bucket.prod_bucket.id}/${each.value}/"
    input_format  = "org.apache.hadoop.mapred.SequenceFileInputFormat"
    output_format = "org.apache.hadoop.hive.ql.io.HiveSequenceFileOutputFormat"

    ser_de_info {
      name                  = "DeltaSerDe"
      serialization_library = "org.apache.hadoop.hive.serde2.lazy.LazySimpleSerDe"
    }
  }

  depends_on = [aws_glue_catalog_database.dbs]
}

# ------------------------------------------------------------------------------
# 3. Gold Fact Delta Tables Registration
# ------------------------------------------------------------------------------
resource "aws_glue_catalog_table" "gold_facts" {
  for_each      = local.gold_fact_tables
  name          = each.key
  database_name = "${local.catalog_databases[3]}_${var.environment}" # solar_gold_prod
  table_type    = "EXTERNAL_TABLE"

  parameters = {
    "spark.sql.sources.provider" = "delta"
    "classification"             = "delta"
  }

  storage_descriptor {
    location      = "s3://${aws_s3_bucket.prod_bucket.id}/${each.value}/"
    input_format  = "org.apache.hadoop.mapred.SequenceFileInputFormat"
    output_format = "org.apache.hadoop.hive.ql.io.HiveSequenceFileOutputFormat"

    ser_de_info {
      name                  = "DeltaSerDe"
      serialization_library = "org.apache.hadoop.hive.serde2.lazy.LazySimpleSerDe"
    }
  }

  depends_on = [aws_glue_catalog_database.dbs]
}

# ------------------------------------------------------------------------------
# 4. Published Serving Parquet Tables Registration (Athena & Spectrum Direct)
# ------------------------------------------------------------------------------
resource "aws_glue_catalog_table" "published_parquet" {
  for_each      = local.published_tables
  name          = each.key
  database_name = "${local.catalog_databases[0]}_${var.environment}" # solar_fleet_prod
  table_type    = "EXTERNAL_TABLE"

  parameters = {
    "classification" = "parquet"
  }

  storage_descriptor {
    location      = "s3://${aws_s3_bucket.prod_bucket.id}/${each.value}/"
    input_format  = "org.apache.hadoop.hive.ql.io.parquet.MapredParquetInputFormat"
    output_format = "org.apache.hadoop.hive.ql.io.parquet.MapredParquetOutputFormat"

    ser_de_info {
      name                  = "ParquetHiveSerDe"
      serialization_library = "org.apache.hadoop.hive.ql.io.parquet.serde.ParquetHiveSerDe"
    }
  }

  depends_on = [aws_glue_catalog_database.dbs]
}

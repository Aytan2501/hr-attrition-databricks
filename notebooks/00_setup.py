# Databricks notebook source
# MAGIC %sql
# MAGIC CREATE SCHEMA IF NOT EXISTS workspace.hr_analytics;
# MAGIC CREATE VOLUME IF NOT EXISTS workspace.hr_analytics.raw_files;
# MAGIC LIST '/Volumes/workspace/hr_analytics/raw_files/'
# MAGIC
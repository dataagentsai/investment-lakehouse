# Databricks notebook source
# Shared setup. Every notebook starts with:  %run ./_common
import os
import sys

sys.path.append(os.path.abspath("../src"))
import pipeline as p  # noqa: E402

dbutils.widgets.text("catalog", "invest")
CATALOG = dbutils.widgets.get("catalog")
FEEDS = p.load_feeds(os.path.abspath("../config/feeds.json"))
DROP = f"/Volumes/{CATALOG}/landing/drop"          # the drop point: sources write here
CHECKPOINTS = f"/Volumes/{CATALOG}/landing/checkpoints"
OUTBOUND = f"/Volumes/{CATALOG}/gold/outbound"     # files we deliver

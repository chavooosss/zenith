#!/usr/bin/env bash
# Enterprise dashboard'u API kaynağına kopyala.
cp enterprise/zenith-dashboard/static/index.html crates/zenith-api/src/dashboard.html
echo "Dashboard synced: enterprise → api"
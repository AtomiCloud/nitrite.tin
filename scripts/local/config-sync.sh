#!/usr/bin/env bash
set -euo pipefail

rm -rf ./infra/consumer_chart/app/
cp -r ./config/app/ ./infra/consumer_chart/app/

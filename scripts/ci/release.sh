#!/usr/bin/env bash
set -euo pipefail

rm -f .git/hooks/*
sg release -i npm

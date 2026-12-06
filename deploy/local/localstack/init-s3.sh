#!/bin/sh
# LocalStack ready hook: create the dev data bucket.
set -eu
awslocal s3 mb s3://cheaptable

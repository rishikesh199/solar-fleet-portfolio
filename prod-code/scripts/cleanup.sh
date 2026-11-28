#!/bin/bash
# cleanup.sh - Safe AWS resource cleanup script

set -e

ENV=${1:-dev}

echo "⚠️  WARNING: This will destroy AWS resources in the '$ENV' environment."
read -p "Are you sure you want to proceed? (y/N) " -n 1 -r
echo
if [[ ! $REPLY =~ ^[Yy]$ ]]
then
    echo "Cleanup aborted."
    exit 1
fi

echo "Proceeding with Terraform destroy (interactive approval required)..."

cd infra/terraform
terraform destroy -var="environment=${ENV}"

echo "Terraform destroy complete."

# Empty S3 buckets that might have been retained
echo "Checking for retained S3 buckets..."
BUCKETS=$(aws s3api list-buckets --query "Buckets[?contains(Name, 'solar-fleet-data-${ENV}')].Name" --output text)

for BUCKET in $BUCKETS; do
    read -p "Do you want to empty and delete retained bucket ${BUCKET}? (y/N) " -n 1 -r
    echo
    if [[ $REPLY =~ ^[Yy]$ ]]
    then
        echo "Emptying ${BUCKET}..."
        aws s3 rm "s3://${BUCKET}" --recursive
        echo "Deleting ${BUCKET}..."
        aws s3api delete-bucket --bucket "${BUCKET}"
    else
        echo "Skipping bucket ${BUCKET}."
    fi
done

echo "Cleanup finished successfully."

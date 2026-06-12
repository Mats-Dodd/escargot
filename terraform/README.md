# Benchmark infrastructure

Provisions a throwaway S3 bucket for running the walkthrough benchmarks against
real S3. Objects auto-expire (default 1 day) so runs don't accumulate cost.

## Usage

```sh
cd terraform
terraform init
terraform apply

# Wire the outputs into the benchmark environment:
export AWS_REGION="$(terraform output -raw region)"
export BENCH_BUCKET="$(terraform output -raw bucket)"
```

AWS credentials are taken from your environment / profile (SSO, `AWS_PROFILE`,
or `AWS_ACCESS_KEY_ID` + `AWS_SECRET_ACCESS_KEY`). The running identity needs
`s3:PutObject`, `s3:GetObject`, `s3:ListBucket`, and `s3:DeleteObject` on the
bucket.

Tear everything down with `terraform destroy` (the bucket is `force_destroy`).

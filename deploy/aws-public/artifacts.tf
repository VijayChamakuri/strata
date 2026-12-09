resource "aws_s3_bucket" "artifacts" {
  bucket        = "${local.project}-${local.account}"
  force_destroy = var.name != "live"
}

resource "aws_s3_bucket_public_access_block" "artifacts" {
  bucket                  = aws_s3_bucket.artifacts.id
  block_public_acls       = true
  block_public_policy     = true
  ignore_public_acls      = true
  restrict_public_buckets = true
}

resource "aws_s3_bucket_lifecycle_configuration" "artifacts" {
  bucket = aws_s3_bucket.artifacts.id
  rule {
    id     = "expire-bootstrap"
    status = "Enabled"
    filter {
      prefix = "bootstrap/"
    }
    expiration {
      days = 62
    }
  }
}

resource "aws_s3_object" "image" {
  bucket      = aws_s3_bucket.artifacts.id
  key         = "bootstrap/image.tar"
  source      = var.image_tar
  source_hash = filemd5(var.image_tar)
}

resource "aws_s3_object" "status" {
  bucket      = aws_s3_bucket.artifacts.id
  key         = "bootstrap/status.py"
  source      = "${path.module}/status.py"
  source_hash = filemd5("${path.module}/status.py")
}

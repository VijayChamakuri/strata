output "server_private_ips" {
  value = [for s in aws_instance.server : s.private_ip]
}

output "server_public_ips" {
  value = [for s in aws_instance.server : s.public_ip]
}

output "client_private_ip" {
  value = aws_instance.client.private_ip
}

output "client_public_ip" {
  value = aws_instance.client.public_ip
}

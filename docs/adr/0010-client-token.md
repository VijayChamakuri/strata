# ADR 0010: Client bearer authentication

Status: accepted.

Configure `STRATA_CLIENT_TOKEN` with a shared token to require the gRPC metadata `authorization: Bearer <token>` on the client listener. The tonic interceptor runs before the Node, Log, Cluster and Broker handlers. Missing and incorrect credentials return `UNAUTHENTICATED`. Unset or empty configuration keeps the client listener open. The CLI sends the configured token with its requests.

Authentication covers the client listener. Raft peer RPCs and the metrics endpoint use their own listeners. The bearer token authenticates clients over plaintext gRPC, so deployments use a private network or terminate TLS in front of the client listener.

The public deployment uploads a Docker environment file to its private bootstrap bucket. The nodes load the same token at launch, and the internal writer inherits it when running the CLI in the node container. Terraform references the file by path and checksum. The status page and its static export contain cluster observations.

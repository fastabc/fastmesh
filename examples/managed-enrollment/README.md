# Managed Enrollment

[English](README.md) · [中文](README.zh.md)

This example demonstrates managed node onboarding and lifecycle management using
FastMesh public APIs:

1. Configure `spiffe.X509Issuer` with `controller.WithEnrollment` and mount
   `Controller.EnrollmentHandler()` on a host HTTPS listener (`tls.RequestClientCert`).
2. Issue single-use enrollment tokens via `Controller.CreateEnrollmentToken`.
3. Enroll nodes with `node.Enroll` (local key generation, CSR signing, and persistence
   in `StateDir`) and reload offline with `node.Enroll(ctx, node.EnrollmentOptions{StateDir: ...})`.
4. Establish a live mTLS TCP connection between `worker` and `echo`.
5. Rotate credentials without a token using `node.RenewEnrollment`.
6. Revoke the node with `Controller.RevokeNode` and remove its authorization policy to verify
   immediate connection teardown and `403` rejection on subsequent renewal attempts.

## Run

```sh
GOWORK=off go run ./examples/managed-enrollment
```

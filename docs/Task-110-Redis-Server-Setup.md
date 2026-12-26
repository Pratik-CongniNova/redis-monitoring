# Task 110 – Redis Server Setup

## 1. Environment
- Operating System: Ubuntu on WSL2
- Redis Version: 7.0.15
- Deployment Type: Local WSL2
- Redis Port: 6379
- Service Name: redis-server

## 2. Installation Verification

Command:
redis-server --version

## 3. Service Management

Start Redis:
sudo systemctl start redis-server

Check status:
sudo systemctl status redis-server

Enable at startup:
sudo systemctl enable redis-server

## 4. Connectivity Validation

Command:
redis-cli PING

Expected output:
PONG

## 5. Network Configuration

Redis bind address:
127.0.0.1

Protected mode:
yes

Port:
6379

## 6. Deployment Status

Redis is installed and running successfully
inside Ubuntu on WSL2.

Local connectivity has been validated.

Note: This deployment is on WSL2, not AWS EC2.

## 7. Network Connectivity Validation

Redis listening interfaces:
- IPv4: 127.0.0.1:6379
- IPv6: [::1]:6379

Windows-to-WSL connectivity:
- Command: Test-NetConnection localhost -Port 6379
- Result: TcpTestSucceeded = True

Security:
Redis is bound to localhost and is not
directly exposed to external network interfaces.

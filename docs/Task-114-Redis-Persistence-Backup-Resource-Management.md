# Task 114 – Redis Persistence, Backup & Resource Management

## 1. Environment
- OS: Ubuntu on WSL2
- Redis version: 7.0.15
- Redis service: redis-server
- Redis port: 6379
- Timezone: Asia/Kolkata

Note: This implementation was performed in WSL2, not on a dedicated production server.

## 2. Persistence Configuration

### RDB
- Snapshot schedule: save 3600 1 300 100 60 10000
- Database directory: /var/lib/redis
- Database file: dump.rdb
- RDB last save status: ok

### AOF
- appendonly: yes
- appendfsync: everysec
- auto-aof-rewrite-percentage: 100
- auto-aof-rewrite-min-size: 64mb
- AOF write status: ok

## 3. Resource Management
- maxmemory: 512mb
- maxmemory-policy: allkeys-lru
- Maximum clients: 10000
- Connected clients during validation: 1
- Blocked clients: 0

## 4. Access Control
- Dedicated backupuser with INFO and BGSAVE permissions.
- Dedicated monitoruser with PING and INFO permissions.
- appuser restricted to app:* keys with GET, SET and DEL.
- Admin account used for ACL administration.
- Password files protected with Linux permissions 600.

## 5. Backup Implementation
- Java program: RedisBackup.java
- Backup destination: /var/backups/redis/
- Backup format: timestamped RDB snapshots.
- Backup ownership: praut:praut
- Backup file permissions: 600.
- Manual backup execution: successful.
- Cron-like environment test: successful.

## 6. Automated Scheduling

Health monitoring runs every five minutes:

- Java program: RedisHealthCheck.java
- Log: redis-monitor.log
- Cron execution: verified.

Daily backup schedule:

- Schedule: 2:00 AM daily
- Java program: RedisBackup.java
- Log: redis-backup.log
- Cron execution: verified using a temporary 11:39 AM schedule.
- Original 2:00 AM schedule restored after testing.

## 7. Restore Validation
- Created an isolated restore-test directory.
- Copied an RDB backup into the directory.
- Started a temporary Redis instance on port 6380.
- PING returned PONG.
- GET app:restore-test returned restore-check-2026.
- Temporary Redis instance was stopped.
- Main Redis instance on port 6379 was not modified.

## 8. Resource and Persistence Validation
- RDB background save completed successfully.
- AOF rewrite completed successfully.
- AOF write status was ok.
- Memory limit and eviction policy verified.
- Client connection limits and blocked-client count inspected.

## 9. Backup Locations
- Automated RDB snapshots: /var/backups/redis/
- Manual project backup copies: ~/redis-monitoring/backups/
- Restore test files: ~/redis-monitoring/restore-test/

The Java backup program automates RDB backups. AOF files were copied manually; automated AOF backup is not configured.

## 10. Remaining Limitations
- Implementation and validation were performed in WSL2.
- WSL2 scheduled jobs depend on the WSL environment remaining available.
- Dedicated production-server deployment and validation remain separate work.
- The first regular 2:00 AM backup is still awaiting its scheduled run.

## 11. Conclusion
Redis persistence, resource configuration, ACL-based backup access,
Java RDB backup automation, isolated restore validation and scheduled
health monitoring were implemented and tested in WSL2.

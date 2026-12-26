# Task 113 – Redis Security & Access Control

## 1. Objective
Implement Redis ACL-based authentication, dedicated application and
administrator users, least-privilege access, and secure Redis access.

## 2. Implementation Details

### ACL Configuration
- Configured ACL file: `/etc/redis/user.acl`
- ACL file owner: `redis`
- ACL file permissions: `640`
- Configured Redis to load the ACL file.

### Application User
- Username: `appuser`
- Authentication: Password enabled
- Allowed key pattern: `app:*`
- Allowed commands: GET, SET, DEL
- Other key namespaces are restricted.

### Administrator User
- Username: `admin`
- Authentication: Password enabled
- Administrative permissions: `+@all`
- Credentials are not stored in this documentation.

### Default User
- Disabled using Redis ACL.
- Verified with `ACL GETUSER default`.
- Default user flags include `off`.

## 3. Network Security
- Redis binds to localhost (`127.0.0.1` and `::1`).
- UFW firewall is active.
- Default incoming traffic policy is deny.
- No inbound firewall rule allows Redis port 6379.
- Redis is not publicly exposed.

## 4. Validation Results

| Test | Result |
|---|---|
| Admin authentication | Passed |
| App user authentication | Passed |
| App user SET on app:* | Passed |
| App user GET on app:* | Passed |
| App user access to other:* | Blocked (NOPERM) |
| Unauthenticated PING | Blocked (NOAUTH) |
| Default user disabled | Verified |
| ACL SAVE | Successful |
| Test key cleanup | Successful |

## 5. Security Outcome
Redis ACL authentication is enabled. Dedicated admin and application
users are configured. Application access is restricted to the
`app:*` key namespace and the required GET, SET and DEL commands.
Unauthenticated access and unauthorized key access are blocked.

## 6. Environment Limitation
Implementation and validation were performed in Ubuntu under WSL2.
Redis is configured for localhost access. Deployment and validation
on a dedicated production server were not performed.

## 7. Conclusion
The Redis security and access-control configuration was implemented
and the required authentication and authorization checks passed.

# Laptop Setup Guide (Windows / macOS / Linux)

Goal: ~30 minutes mein pura dev environment chalu, aur `GET /api/v1/ping` se confirm ho jaye.

## 1. Tools install karo

| Tool | Version | Check command |
|---|---|---|
| JDK (Temurin/OpenJDK) | **21** | `java -version` |
| Maven | 3.9+ | `mvn -v` |
| Docker Desktop (ya Docker Engine + Compose v2) | latest | `docker compose version` |
| Git | any | `git --version` |
| k6 (Week 6) | latest | `k6 version` |
| IDE | IntelliJ IDEA (Community chalega) ya VS Code + Java extensions | |

**Install shortcuts**

- **Windows (PowerShell, winget):**
  ```powershell
  winget install EclipseAdoptium.Temurin.21.JDK
  winget install Apache.Maven   # agar na mile toh zip se install karo: https://maven.apache.org/download.cgi
  winget install Docker.DockerDesktop
  winget install Git.Git
  winget install k6.k6
  ```
  Docker Desktop install ke baad **restart** + WSL2 enable karna padta hai.
- **macOS (Homebrew):**
  ```bash
  brew install --cask temurin@21 docker
  brew install maven git k6
  ```
- **Ubuntu/Debian:**
  ```bash
  sudo apt update && sudo apt install -y openjdk-21-jdk maven git
  # Docker: https://docs.docker.com/engine/install/ubuntu/  (compose plugin ke saath)
  ```

**Docker ko memory do:** Kafka + Postgres + Grafana ke liye Docker Desktop mein kam se kam **4 GB RAM** allocate karo (Settings → Resources).

## 2. Project folder ready karo

Zip extract karke:

```bash
cd webhook-engine
git init
git add . && git commit -m "chore: initial project scaffold"
```

Maven wrapper (optional, par achha hai taaki CI/doosre log bina Maven install ke build kar sakein):

```bash
mvn wrapper:wrapper
```

## 3. Infra start karo

```bash
docker compose up -d
docker compose ps
```

Sab services `healthy`/`running` honi chahiye (Kafka ko ~30 sec lag sakta hai). `kafka-init` ek baar chalke `Exited (0)` ho jata hai, yeh normal hai.

Topics check:
```bash
docker compose logs kafka-init
```
Output mein `events.incoming` aur `events.dlq` dikhne chahiye.

| Service | URL / Port | Login |
|---|---|---|
| Postgres | `localhost:5432` db `webhook` | `webhook` / `webhook` |
| Redis | `localhost:6379` | none |
| Kafka | `localhost:9092` | none |
| Kafka UI | http://localhost:8081 | none |
| Prometheus | http://localhost:9090 | none |
| Grafana | http://localhost:3000 | `admin` / `admin` |

## 4. App chalao

```bash
mvn spring-boot:run          # ya ./mvnw spring-boot:run
```

Startup par Flyway automatically `V1__init.sql` apply karega aur tables ban jayengi.

## 5. Verify karo (sab pass hona chahiye)

```bash
# 1. App up hai? (db, redis, kafka health bhi dikhega)
curl -s localhost:8080/actuator/health

# 2. Virtual threads on hain? -> "virtualThread": true
curl -s localhost:8080/api/v1/ping

# 3. Metrics expose ho rahe hain?
curl -s localhost:8080/actuator/prometheus | head

# 4. Tables bani?
docker exec -it webhook-postgres psql -U webhook -d webhook -c "\dt"
# expected: tenants, events, delivery_attempts, flyway_schema_history

# 5. Prometheus ne app scrape kiya? http://localhost:9090/targets  -> webhook-engine = UP
```

Ya ek hi command mein: `bash scripts/verify.sh` (Windows par Git Bash mein).

## 6. Rozana ka workflow

```bash
docker compose up -d          # din shuru
mvn spring-boot:run           # app
docker compose down           # din khatam (data safe)
docker compose down -v        # sab data wipe (fresh start)
```

## 7. Common problems

| Problem | Fix |
|---|---|
| `port is already allocated` (5432/6379/9092) | Local Postgres/Redis band karo, ya `docker-compose.yml` mein left port badlo (e.g. `5433:5432`) aur `DB_URL` set karo. |
| App start par `Connection refused` Postgres/Kafka | `docker compose ps` dekho, healthy hone do. |
| `UnsupportedClassVersionError` / `invalid target release: 21` | `java -version` 21 nahi hai. `JAVA_HOME` sahi JDK par point karo. |
| Prometheus target DOWN | Windows/Mac: app host par chal raha ho, port 8080. Linux: compose mein `host-gateway` pehle se set hai. |
| Kafka container baar-baar restart | Docker ko RAM badhao. `docker compose logs kafka` dekho. |
| Flyway checksum error (migration edit kiya) | Dev mein: `docker compose down -v` karke fresh start. **Applied migration kabhi edit mat karo, nayi `V2__...sql` banao.** |
| Windows par `verify.sh` na chale | Git Bash use karo, ya upar ke curl commands manually chalao. |

## 8. Ab kya?

Setup verify hone ke baad Week 1 shuru: tenant API, API key hashing, auth filter, `POST /events`.

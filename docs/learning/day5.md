# Day 5 — Docker, CI/CD, README (Hinglish)

## 1. Kya banaya aur kyun
Ab tak system chalane ke liye venv, kai scripts aur do-teen compose files chahiye thi. Aaj har service ko **container** banaya aur `infra/docker-compose.app.yml` se poora system (kafka, kafka-init, 3 producers, db_sink, api, web, prometheus, grafana) ek command mein chalta hai. Upar se **CI** (har push par lint, test, build) aur **CD** (main par images GHCR mein publish). Purani compose files aur scripts waise hi hain.

## 2. Concepts

**Dockerfile** = image banane ki recipe. Har instruction ek **layer** banati hai, aur layers cache hoti hain. Isliye pehle requirements copy + `pip install`, baad mein code copy: code badle toh dependencies dobara install nahi hoti. **Image** = packed filesystem, **container** = us image ka chalta hua process.

**Multi-stage build** (`web/Dockerfile`): stage 1 mein Node se `npm ci && npm run build`. Stage 2 mein sirf nginx + `dist/` copy. Final image mein Node, `node_modules` aur source code nahi hota: chhoti image, kam attack surface.

**Non-root kyun**: container ke andar process agar root hai aur koi use hack kar le, toh uske paas container mein poori power hai, aur container escape bug ho toh host par bhi khatra. Hamare Python containers uid `10001` par aur nginx uid `101` par chalte hain (maine `id -u` se check kiya).

**.dockerignore**: build context se files bahar rakhta hai. Sabse zaroori `.env`: image mein secret chala gaya toh image kheenchne wala koi bhi padh sakta hai. Secrets **run time** par `env_file` se aate hain. Aur har container ko sirf zaroori secret: api ke liye `DATABASE_URL: ""` (owner login khali), use sirf read-only URL milta hai.

**Pinned deps**: `infra/docker/constraints.txt` mein exact versions. Aaj aur 6 mahine baad same versions install honge.

**Healthcheck**: Docker container ke andar ek command baar-baar chalata hai; pass = `healthy`. "Process chal raha hai" aur "kaam karne layak hai" alag baatein hain.
- Kafka: broker API call. Producers/sink: `/metrics` jawab de. Web: `wget /`.
- **API ka check jaan-boojh kar DB ko nahi chhoota** (`/openapi.json`). `/api/health` Neon query karta hai; har 15 sec par chalta toh Neon kabhi suspend nahi hota aur free compute hours jal jaate.

**depends_on**: sirf `depends_on` bas *start order* deta hai. `condition: service_healthy` matlab "tab tak ruko jab tak healthy na ho". `kafka-init` ek baar chalke band ho jaata hai, isliye uske liye `condition: service_completed_successfully`. Warna producer topic banne se pehle message bhejta.

**Listeners**: containers ke beech `kafka:29092` (INTERNAL). `localhost` container ke andar uska khud ka matlab hota hai, isliye Prometheus bhi ab `bluesky:8001` jaise **service names** se scrape karta hai (`prometheus.app.yml`).

**CI vs CD**
- **CI (Continuous Integration)**: har push/PR par automatically check karo ki code toota toh nahi: `ruff`, `pytest`, `dbt parse`, web build, docker build.
- **CD (Continuous Delivery/Deployment)**: check pass hone par artifact aage bhejo. Hum **delivery** karte hain (images publish). **Deployment** (server par chalana) abhi nahi hai.

**GHCR** (GitHub Container Registry, `ghcr.io`): Docker images rakhne ki jagah, GitHub ke andar. Login ke liye `GITHUB_TOKEN`: har run ke liye GitHub khud banata hai aur run ke baad expire. Koi password store nahi karna. `permissions: packages: write` sirf images job ko diya hai (least privilege). Do tags: **SHA** (exactly kaunsa commit, rollback ke liye) aur **latest** (sabse naya, badalta rehta hai).

## 3. File-by-file
- `infra/docker/api.Dockerfile`: `python:3.12-slim`, deps, `api/` aur `_marts.yml` (Text-to-SQL prompt isi se banta hai), `USER app`.
- `producers.Dockerfile` / `db_sink.Dockerfile`: `streaming/` + `config/`. `mkdir .state && chown app`: cursor files ka volume non-root likh sake. Producers ek hi image, `command:` se bluesky/wikipedia/hackernews.
- `web/nginx.conf`: `/api/` ko `http://api:8000` par proxy (Vite dev proxy ka production version, CORS ki zaroorat nahi). `try_files ... /index.html` React ke liye. `proxy_read_timeout 120s` kyunki LLM slow ho sakta hai.
- `docker-compose.app.yml`: `x-producer`, `x-stream-env` = YAML anchors (repeat se bachne ke liye). Har service par `mem_limit`. Ports sirf `127.0.0.1` par (LAN ko nahi dikhte). `stop_grace_period: 30s` taaki sink flush + commit kar sake.
- `.github/workflows/ci.yml`: teen jobs. `images` ka `needs: [lint-test, web]`: test fail toh publish nahi. `PUSH` sirf `push` + `main` par true; PR par build hota hai, push nahi. `matrix` se 4 images parallel. `cache-from: type=gha` se agla build tez.
- `ruff.toml`: rules explicitly likhe (`E4, E7, E9, F`), taaki naya ruff version achanak CI na tode.
- `yt_daily.yml`: `checkout` aur `setup-python` ke naye major versions (Node 20 deprecation warning ka fix).

**Aaj kya dekha (real)**: 9 containers chal rahe the, settle hone ke baad total ~945 MiB (budget 2.5 GB). Start-up ke 2-3 minute CPU bahut busy tha (JVM, Grafana migrations), usme sink ko DNS error aur Kafka session timeout aaya, offset commit 3 baar fail hua; baad mein 2 duplicates aaye jo DB ne ignore kiye. Gemini ne `503 high demand` aur phir quota khatam bataya; API ne saaf error diya.

## 4. Dry run: ek real record (aaj container stack se)
1. **Source**: Bluesky Jetstream se post, `did:plc:57j4dnzyvdjl2bici4u3oero`, rkey `3n3qz5n3ic42a`, time `2026-12-03 09:56:49.273 UTC`. Text shuru: "The uncomfortable part of letting Claude approve its own work".
2. **`bluesky` container**: `KeywordFilter` ne `["anthropic", "claude"]` match kiya, `topic_group=ai_tech`, `event_id = did/rkey`.
3. **Kafka**: `kafka:29092` par topic `raw.bluesky`, **partition 1, offset 24**.
4. **`db_sink` container**: batch mein liya, `INSERT ... ON CONFLICT (source, event_id) DO NOTHING`.
5. **Neon**: `raw.stream_events` mein `ingested_at = 09:56:55.450 UTC`, yaani post se DB tak ~6.2 sec (5 sec ka batch wait isi mein hai).
6. **Offset commit**: DB commit ke baad offset 25 (agla padhne wala).
7. **UI**: `dbt build` ke baad hi mentions chart mein dikhega. Status tile "newest stream event" turant dikhata hai (live view).

## 5. Interview questions
1. **Image aur container mein fark?** Image read-only template (layers), container us image ka chalta instance apni writable layer ke saath. Data bachana ho toh volume.
2. **Multi-stage build kyun?** Build tools (Node, compilers) final image mein nahi jaate: chhoti image, tez pull, kam vulnerabilities.
3. **`depends_on` kaafi kyun nahi?** Wo sirf start order deta hai; service ready hone ka wait nahi. Healthcheck + `condition: service_healthy` chahiye. Phir bhi app mein retry/backoff hona chahiye, kyunki dependency baad mein bhi gir sakti hai.
4. **CI aur CD mein fark? Tumhare project mein?** CI = har change verify (lint, test, build). CD = verified artifact deliver/deploy. Mere yahan main par images GHCR jaati hain; auto-deploy abhi nahi.
5. **Secrets Docker/CI mein kaise handle kiye?** Image mein kabhi nahi (`.dockerignore`, `ENV`/`ARG` mein bhi nahi); run time par `env_file`; har service ko sirf zaroori secret; CI mein short-lived `GITHUB_TOKEN`. Sabak: password rotate karo toh GitHub secret bhi update karo (hamara collector 6 din fail raha).

## 6. Commands
```powershell
docker compose --env-file .env -f infra/docker-compose.app.yml up -d --build --wait
docker compose --env-file .env -f infra/docker-compose.app.yml ps
docker stats --no-stream
docker compose --env-file .env -f infra/docker-compose.app.yml down
```

## 7. Baad ka fix: `dbt build` browser login kyun maang raha tha
**Wajah**: `.venv` mein `dbt-state` plugin pada tha (27 Nov 19:14 ko install hua; dbt-core 1.13 pre-release ise dependency maanta hai, hamara pinned 1.12.7 nahi, toh sabse sambhav yahi hai ki pehle 1.13 aaya aur downgrade par pip ne plugin nahi hataya). dbt-core har `dbt_*` naam ka installed module **khud load** karta hai, isliye bina kisi setting ke active tha.
**Pehle kyun nahi dikha**: 27 Nov ke log mein bhi `dbt-state ... enabled` tha, par woh run bina terminal (non-interactive) ke tha, toh sirf `No credentials` warning deke aage badh gaya. Asli terminal (TTY) mein wahi plugin browser kholta hai.
**Fix**: (1) plugin aur uske 15 saathi packages uninstall + `constraints.txt` se hataye, (2) guard `RUN_CACHE_DISABLED=true` (`dbt_cli.py`, Airflow compose, CI), (3) CI check ki `dbt-state` installed na ho. `DBT_ENGINE_MANAGE_STATE` use nahi kiya kyunki dbt-core 1.12 us par deprecation warning deta hai. Docker app images mein dbt hai hi nahi.
**Sabak**: `pip uninstall`/downgrade dependencies ko saaf nahi karta; shak ho toh venv dobara banao. `pip show X` mein `Required-by:` khali = orphan ho sakta hai.

## 8. Baad ka fix: views wala dbt test collector gap ke baad fail hua
**Kya hua**: `assert_no_large_negative_views_gained` ek LIVE stream (`O2zSY48xNww`) par fail hua: 27 Nov ko 541,706 views, 3 Dec ko 538,825, yaani -2,881 (0.53%). Limit flat 0.5% (2,709) thi.
**Wajah**: limit ek din ke gap ke hisaab se socha tha, par collector 6 din fail raha, toh `views_gained` poore 6 din ka farak tha. Likes bhi gire the, isliye yeh YouTube ka correction lagta hai, pipeline bug nahi.
**Fix**: `greatest(100, 0.005 * days_since_prev * previous_views)`. Is row ke liye limit ab ~16,251. Roz ke snapshot (`days_since_prev = 1`) par test pehle jitna hi strict hai. `severity: warn` nahi kiya, kyunki tab asli kharab data bhi pipeline nahi rokta.
**Trade-off**: lambe gap ke baad test dheela ho jaata hai (30 din = 15%).
**Sabak**: data test ke assumptions (yahan "snapshots roz aate hain") likho aur code mein dikhao.

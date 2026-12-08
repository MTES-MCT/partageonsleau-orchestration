FROM node:24.22.3-alpine3.24@sha256:116b800c3754b440ee0aa3ed2f20f5bf3d99a554bfd9adeea09ea8017f6e85f5 AS base
RUN apk upgrade --no-cache && apk add --no-cache 'libcrypto3>=3.5.9-r2' 'libssl3>=3.5.9-r2'
WORKDIR /app
COPY package.json ./
RUN npm install --global "$(node -p 'require("./package.json").packageManager')" --ignore-scripts --no-audit --no-fund

FROM base AS builder

WORKDIR /app

COPY package.json package-lock.json .npmrc ./
RUN npm ci

COPY tsconfig.json ./
COPY index.ts ./
COPY src ./src
COPY scripts/gidaf-pdo.ts ./scripts/gidaf-pdo.ts

RUN npm run build
RUN npm prune --omit=dev

FROM base AS runner

WORKDIR /app

ENV NODE_ENV=production
ENV NODE_OPTIONS=--use-openssl-ca
ENV PORT=4000
ARG PLE_WEBHOOK_BEHIND_PROXY=0
ENV PLE_WEBHOOK_BEHIND_PROXY=$PLE_WEBHOOK_BEHIND_PROXY

RUN apk add --no-cache dumb-init ca-certificates \
  && rm -rf /usr/local/lib/node_modules/npm /opt/yarn-* \
  && rm -f /usr/local/bin/npm /usr/local/bin/npx /usr/local/bin/yarn /usr/local/bin/yarnpkg


COPY package.json package-lock.json .npmrc ./
COPY --from=builder /app/node_modules ./node_modules
COPY --from=builder /app/dist ./dist

ARG ENV_NAME=testing

# A managed Redis CA must belong to the target instance. Never fall back to a
# certificate copied from another environment.
COPY deploy/certs /tmp/redis-certs
RUN set -eu; \
  redis_ca="/tmp/redis-certs/${ENV_NAME}/redis-ca.pem"; \
  test -s "$redis_ca"; \
  install -m 0644 "$redis_ca" /usr/local/share/ca-certificates/scw-redis-ca.crt; \
  update-ca-certificates; \
  rm -rf /tmp/redis-certs

EXPOSE 4000

ENTRYPOINT ["dumb-init", "--"]

CMD ["node", "dist/index.js"]

FROM alpine:3.24@sha256:f59abe656b692d901e184be3445e084786602108599d2a51d229c0f5a48c71bf AS alpine
FROM alpine AS node_archive
ADD --checksum=sha256:7b35d1d9da56face34504facaebbcdc8118cfcd691d20ae7cf23eeffac6fa595 https://nodejs.org/dist/v24.24.0/node-v24.24.0-linux-x64-musl.tar.xz /node.tar.xz

FROM alpine AS base
RUN --mount=type=bind,from=node_archive,source=/node.tar.xz,target=/tmp/node.tar.xz \
    test "$(apk --print-arch)" = x86_64 \
    && apk upgrade --no-cache \
    && apk add --no-cache 'busybox>=1.37.0-r34' libstdc++ libatomic 'libcrypto3>=3.5.9-r2' 'libssl3>=3.5.9-r2' \
    && apk add --no-cache --virtual .extract-deps xz \
    && tar -xJf /tmp/node.tar.xz -C /usr/local --strip-components=1 \
    && apk del .extract-deps \
    && node --version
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
